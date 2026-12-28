package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
)

type TableDigest struct {
	RowCount int64
	HashHex  string
}

type VerifyResult struct {
	TargetLSN  pglogrepl.LSN
	AppliedLSN pglogrepl.LSN
	CaughtUp   bool
	Source     TableDigest
	Dest       TableDigest
	Match      bool
}

// this fucntion will let us know thow far has wal advanced right now
func currentSourceLSN(ctx context.Context, source *pgx.Conn) (pglogrepl.LSN, error) {
	var s string
	if err := source.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&s); err != nil {
		return 0, fmt.Errorf("query source current wal lsn: %w", err)
	}
	lsn, err := pglogrepl.ParseLSN(s)
	if err != nil {
		return 0, fmt.Errorf("parse source lsn %q: %w", s, err)
	}
	return lsn, nil
}

// waits until replicator's checkpoint reaches the finish line, or gives up after a timeout
func waitForZeroLag(ctx context.Context, dest *pgx.Conn, slotName string, targetLSN pglogrepl.LSN, timeout time.Duration) (appliedLSN pglogrepl.LSN, caughtUp bool, err error) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	var last pglogrepl.LSN
	for {
		// Query with ctx, not waitCtx so a timeout never interuppts a query mid flight
		st, found, lerr := loadMigrationState(waitCtx, dest, slotName)
		if lerr != nil {
			if errors.Is(lerr, context.DeadlineExceeded) && ctx.Err() == nil {
				return last, false, nil
			}
			return last, false, lerr
		}

		if found {
			last = st.AppliedLSN
			if st.AppliedLSN >= targetLSN {
				return st.AppliedLSN, true, nil
			}
		}

		select {
		case <-waitCtx.Done():
			if ctx.Err() != nil {
				return 0, false, ctx.Err()
			}
			return last, false, nil
		case <-ticker.C:
		}
	}
}

func buildOrderedSelectSQL(schema TableSchema) (string, error) {
	if len(schema.Columns) == 0 {
		return "", errors.New("schema has no columns")
	}
	if len(schema.PrimaryKeys) == 0 {
		return "", errors.New("schema has no primary keys; cannot order deterministically")
	}

	cols := make([]string, len(schema.Columns))
	for i, c := range schema.Columns {
		cols[i] = pgx.Identifier{c.Name}.Sanitize()
	}
	pks := make([]string, len(schema.PrimaryKeys))
	for i, c := range schema.PrimaryKeys {
		pks[i] = pgx.Identifier{c}.Sanitize()
	}
	table := pgx.Identifier{schema.Schema, schema.Name}.Sanitize()

	return fmt.Sprintf("SELECT %s FROM %s ORDER BY %s",
		strings.Join(cols, ", "), table, strings.Join(pks, ", ")), nil
}

// streams every row, feeds it into one running SHA-256, and counts rows
func hashOrderedRowsTx(ctx context.Context, tx pgx.Tx, selectSQL string) (TableDigest, error) {
	rows, err := tx.Query(ctx, selectSQL)
	if err != nil {
		return TableDigest{}, fmt.Errorf("run digest query: %w", err)
	}
	defer rows.Close()

	h := sha256.New()
	var rowCount int64
	var buf [4]byte

	for rows.Next() {
		raw := rows.RawValues()

		// row boundary: how many columns this row has
		binary.BigEndian.PutUint32(buf[:], uint32(len(raw)))
		h.Write(buf[:])

		for _, v := range raw {
			if v == nil { // SQL NULL
				h.Write([]byte{0})
				continue
			}
			h.Write([]byte{1})
			binary.BigEndian.PutUint32(buf[:], uint32(len(v)))
			h.Write(buf[:])
			h.Write(v)
		}
		rowCount++
	}
	if err := rows.Err(); err != nil {
		return TableDigest{}, fmt.Errorf("iterate rows: %w", err)
	}

	return TableDigest{RowCount: rowCount, HashHex: hex.EncodeToString(h.Sum(nil))}, nil
}

// does this seqeunce
// Get the finish line from the source ->
// Wait for the destination to reach it ->
// Build the query -> Hash the source inside a REPEATABLE READ, READ ONLY transaction ->
// Hash the destination the same way, reading applied_lsn first in that same transaction.
// Compare counts and hashes
func verifyReplication(ctx context.Context, source *pgx.Conn, dest *pgx.Conn, schema TableSchema, slotName string, lagTimeout time.Duration) (VerifyResult, error) {
	var res VerifyResult

	targetLSN, err := currentSourceLSN(ctx, source)
	if err != nil {
		return res, err
	}

	res.TargetLSN = targetLSN

	_, caughtUp, err := waitForZeroLag(ctx, dest, slotName, targetLSN, lagTimeout)
	if err != nil {
		return res, err
	}
	res.CaughtUp = caughtUp

	selectSQL, err := buildOrderedSelectSQL(schema)
	if err != nil {
		return res, err
	}

	opts := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}

	// source
	srcTx, err := source.BeginTx(ctx, opts)
	if err != nil {
		return res, fmt.Errorf("begin source tx: %w", err)
	}
	defer srcTx.Rollback(context.Background())

	srcDigest, err := hashOrderedRowsTx(ctx, srcTx, selectSQL)
	if err != nil {
		return res, fmt.Errorf("hash source: %w", err)
	}
	if err := srcTx.Commit(ctx); err != nil {
		return res, fmt.Errorf("commit source tx: %w", err)
	}

	// dest
	dstTx, err := dest.BeginTx(ctx, opts)
	if err != nil {
		return res, fmt.Errorf("begin dest tx: %w", err)
	}
	defer dstTx.Rollback(context.Background())

	// FIRST statement in the tx: this is what pins the snapshot.
	st, found, err := loadMigrationState(ctx, dstTx, slotName)
	if err != nil {
		return res, err
	}
	if !found {
		return res, fmt.Errorf("no migration state for slot %q", slotName)
	}
	res.AppliedLSN = st.AppliedLSN

	dstDigest, err := hashOrderedRowsTx(ctx, dstTx, selectSQL)
	if err != nil {
		return res, fmt.Errorf("hash dest: %w", err)
	}
	if err := dstTx.Commit(ctx); err != nil {
		return res, fmt.Errorf("commit dest tx: %w", err)
	}

	res.Source, res.Dest = srcDigest, dstDigest
	res.Match = srcDigest.RowCount == dstDigest.RowCount && srcDigest.HashHex == dstDigest.HashHex
	return res, nil
}

// Flaws known
// it wont work under live writes so we we do the verification the writes should be frozen
// becoz if the src takes writes in between the two snapshots are at differenct points in time
// and the hashes differ even if the replication is perfect

// concurrent use of one connection
// so pgx.Conn is not safe for concurrent and if the replication is ussing this while we verify \
// then we might get errors or corruptions
