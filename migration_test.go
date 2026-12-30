package main

import (
	"context"
	"fmt"
	"os"

	//"os/signal"
	"sync"
	//"syscall"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)
const (
	testDBUser     = "user"
	testDBPassword = "password"
	testDBName     = "postgres"
	testSchema     = "public"
	testTable      = "bench_orders"
)
type Container = testcontainers.Container
type Context = context.Context

const postgres_ready string ="database system is ready to accept connections" 
func startPostgres(ctx Context, alias , netName string,)  (*postgres.PostgresContainer,error){
	postgresContainer,err := postgres.Run(ctx,"postgres:16",
		postgres.WithUsername(testDBUser),
		postgres.WithPassword(testDBPassword),
		postgres.WithDatabase(testDBName),
		testcontainers.WithExposedPorts("5432/tcp"),
		testcontainers.WithCmdArgs("-c","wal_level=logical"),
		network.WithNetworkName([]string{alias},netName),
		testcontainers.WithAdditionalWaitStrategy(
			wait.ForLog(postgres_ready).WithOccurrence(2),
			wait.ForListeningPort("5432/tcp"),
		),
	)
	if err != nil {
		return nil,err
	}

	return postgresContainer,nil
}


func BenchmarkMigration(b *testing.B){
	ctx := context.Background() 
	source_pg ,err := startPostgres(ctx,"source","localhost")
	if err != nil {
		b.Fatalf("%v",err)
		return 
	}
	b.Cleanup(func () {
		_ = source_pg.Terminate(context.Background())
	} )
	dest_pg,err := startPostgres(ctx,"dest","localhost")
	if err != nil {
		b.Fatalf("%v",err)
		return 
	}
	b.Cleanup(func () {
		_ = dest_pg.Terminate(context.Background())
	} )
	source_dsn,err := source_pg.ConnectionString(ctx)
	if err != nil {
		b.Fatalf("%v",err)
		return 
	}
	dest_dsn,err := dest_pg.ConnectionString(ctx)
	if err != nil {
		b.Fatalf("%v",err)
		return 
	}
	cfg := loadConfig()
	cfg.SourceDSN=source_dsn
	cfg.DestDSN=dest_dsn
	cfg.Schema=testSchema
	err = runMigrator(ctx,b,cfg)
	if err != nil {
		b.Fatalf("%v",err)
		return 
	}
}


func runMigrator(ctx context.Context, b *testing.B,cfg Config) error {
	source, dest, closeDBs, err := connectDBs(ctx, cfg)
	if err != nil {
		return err
	}
	defer closeDBs()

	schema, err := schemaCheck(ctx, source, dest, cfg)
	if err != nil {
		return err
	}

	migState, found, err := setupMigrationState(ctx, dest, cfg.SlotName)
	if err != nil {
		return err
	}

	b.Logf("PID = %d\n", os.Getpid())

	loadErrCh, stopLoad := startLoadGenerator(ctx, cfg)
	defer stopLoad()

	startLSN, err := resolveStartLSN(b,ctx, cfg, source, dest, migState, found, loadErrCh)
	if err != nil {
		return err
	}

	cdcErrCh, stopCDC := startCDC(ctx, cfg, startLSN)
	defer stopCDC()

	loadErr, cdcErr := waitLoadWindow(ctx, loadErrCh, cdcErrCh, 15*time.Second)
	stopLoad()

	var verifyErr error
	if loadErr == nil && cdcErr == nil && ctx.Err() == nil {
		verifyErr = verifyAndReport(ctx, source, dest, schema, cfg.SlotName)
	}
	stopCDC()

	if loadErr != nil {
		return loadErr
	}
	if cdcErr != nil {
		return cdcErr
	}
	if verifyErr != nil {
		return verifyErr
	}

	fmt.Println("\nReplication and verification completed.")
	return nil
}

// --- Extracted Helper Functions ---

// 1-2. Connect to source and destination databases.
func connectDBs(ctx context.Context, cfg Config) (source, dest *pgx.Conn, cleanup func(), err error) {
	source, err = connectDB(ctx, cfg.SourceDSN)
	if err != nil {
		return nil, nil, nil, err
	}

	dest, err = connectDB(ctx, cfg.DestDSN)
	if err != nil {
		source.Close(context.Background())
		return nil, nil, nil, err
	}

	cleanup = func() {
		source.Close(context.Background())
		dest.Close(context.Background())
	}
	fmt.Println("Connected to source and destination.")
	return source, dest, cleanup, nil
}

// 3-6. Ensure source table exists, inspect schema, generate DDL, and apply to dest.
func schemaCheck(ctx context.Context, source, dest *pgx.Conn, cfg Config) (TableSchema, error) {
	if err := ensureSourceUsersTable(ctx, source); err != nil {
		return TableSchema{}, err
	}
	schema, err := readTableSchema(ctx, source, cfg.Schema, cfg.Table)
	if err != nil {
		return TableSchema{}, err
	}
	ddl, err := buildCreateTableSQL(schema)
	if err != nil {
		return TableSchema{}, err
	}
	if err := applySchemaToDest(ctx, dest, ddl); err != nil {
		return TableSchema{}, err
	}
	return schema, nil
}

// 7. Ensure destination state table exists and load saved state.
func setupMigrationState(ctx context.Context, dest *pgx.Conn, slotName string) (MigrationState, bool, error) {
	if err := ensureMigrationStateTable(ctx, dest); err != nil {
		return MigrationState{}, false, err
	}
	return loadMigrationState(ctx, dest, slotName)
}

// 8. Start background load generator.
func startLoadGenerator(ctx context.Context, cfg Config) (errCh <-chan error, stop func()) {
	loadCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	ch := make(chan error, 1)

	wg.Add(1)
	go runLoadGenerator(loadCtx, LoadConfig{
		DSN:      cfg.SourceDSN,
		Interval: cfg.LoadInterval,
	}, &wg, ch)

	return ch, func() {
		cancel()
		wg.Wait()
	}
}

// 8b. Resume from saved LSN or warm up and take a consistent snapshot.
func resolveStartLSN(
	b *testing.B,
	ctx context.Context,
	cfg Config,
	source, dest *pgx.Conn,
	migState MigrationState,
	found bool,
	loadErrCh <-chan error,
) (pglogrepl.LSN, error) {
	if found && migState.Phase == phaseStreaming {
		fmt.Printf("Resuming from _migration_state: slot=%s applied_lsn=%s\n",
			migState.SlotName, migState.AppliedLSN)
		return migState.AppliedLSN, nil
	}

	warmup := time.NewTimer(1 * time.Second)
	select {
	case loadErr := <-loadErrCh:
		warmup.Stop()
		return 0, loadErr
	case <-ctx.Done():
		warmup.Stop()
		return 0, ctx.Err()
	case <-warmup.C:
	}

	b.ResetTimer()
	b.StartTimer()
	snap, err := takeConsistentSnapshot(ctx, cfg, source, dest, cfg.PublicationName, cfg.SlotName)
	if err != nil {
		return 0, err
	}
	b.StopTimer()
	b.Logf("\nSnapshot completed: slot=%s consistent_point=%s snapshot=%s rows_copied=%d with time %v\n",
		snap.SlotName, snap.ConsistentPoint, snap.SnapshotName, snap.RowsCopied,b.Elapsed())

	startLSN, err := pglogrepl.ParseLSN(snap.ConsistentPoint)
	if err != nil {
		return 0, fmt.Errorf("parse consistent_point %q: %w", snap.ConsistentPoint, err)
	}
	return startLSN, nil
}

// 9. Start CDC streaming from startLSN.
func startCDC(ctx context.Context, cfg Config, startLSN pglogrepl.LSN) (errCh <-chan error, stop func()) {
	cdcCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	ch := make(chan error, 1)

	wg.Add(1)
	go runCDC(cdcCtx, CDCConfig{
		SourceDSN:       cfg.SourceDSN,
		DestDSN:         cfg.DestDSN,
		SlotName:        cfg.SlotName,
		PublicationName: cfg.PublicationName,
		StartLSN:        startLSN,
	}, &wg, ch)

	return ch, func() {
		cancel()
		wg.Wait()
	}
}

// 10. Wait for the load window to finish, context cancel, or a worker error.
func waitLoadWindow(ctx context.Context, loadErrCh, cdcErrCh <-chan error, duration time.Duration) (loadErr, cdcErr error) {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case loadErr = <-loadErrCh:
	case cdcErr = <-cdcErrCh:
	case <-ctx.Done():
		fmt.Println("\nShutdown signal received...")
	case <-timer.C:
		fmt.Println("\nLoad window finished, stopping load generator...")
	}
	return loadErr, cdcErr
}

// 11. Verify lag=0, row counts, and SHA-256 checksums, then print results.
func verifyAndReport(ctx context.Context, source, dest *pgx.Conn, schema TableSchema, slotName string) error {
	verifyRes, err := verifyReplication(ctx, source, dest, schema, slotName, 5*time.Second)
	if err != nil {
		return err
	}

	fmt.Printf("\nVerification: target_lsn=%s applied_lsn=%s caught_up=%v\n",
		verifyRes.TargetLSN, verifyRes.AppliedLSN, verifyRes.CaughtUp)
	fmt.Printf("  source: rows=%d sha256=%s\n", verifyRes.Source.RowCount, verifyRes.Source.HashHex)
	fmt.Printf("  dest:   rows=%d sha256=%s\n", verifyRes.Dest.RowCount, verifyRes.Dest.HashHex)
	fmt.Printf("  match=%v\n", verifyRes.Match)

	if !verifyRes.Match {
		return fmt.Errorf("verification mismatch between source and destination")
	}
	return nil
}
