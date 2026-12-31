package db

import (
	"context"
	"database/sql/driver"
	"fmt"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/lib/pq"
)

// connector opens every new pool connection with the password the config
// holds at that moment, so a rotated POSTGRES_PASSWORD_FILE reaches the next
// connection the pool opens without a restart.
type connector struct {
	// dsn is the connection string without the password.
	dsn      string
	password pkgconfig.Secret
	// connectTimeout, when set, bounds the dial and the startup handshake. The
	// driver watches the context only while dialling, so a server that accepts
	// the connection and never answers is otherwise waited for without limit.
	connectTimeout time.Duration
}

var _ driver.Connector = connector{}

// sessionSettingsSQL is what the pool sets on each of its connections.
//
// The three limits are those the Dialer has on this side, so Postgres ends the
// session of a client that is gone, and frees the locks it held, within about
// DeadConnectionLimit, or once the statement it still runs for that client ends.
// Without them Postgres first checks a silent client after two hours.
//
// jit = off keeps Postgres from compiling a statement before it runs it. Postgres
// compiles when it expects a statement to cost much, and compiling pays off for a
// statement that computes for seconds. The statements of continuo end in less than
// that, and Postgres can expect far too high a cost of one: compiling it then takes
// longer than running it.
//
// They are statements, not connection parameters, because PgBouncer refuses a
// connection with a parameter it does not know. One message carries them all, so
// they cost one round trip.
var sessionSettingsSQL = fmt.Sprintf(`SET tcp_user_timeout = %d; SET tcp_keepalives_idle = %d; SET tcp_keepalives_interval = %d; SET jit = off`,
	DeadConnectionLimit.Milliseconds(), int(probeAfter.Seconds()), int(probeAfter.Seconds()))

func newConnector(cfg pkgconfig.PostgresConfig) connector {
	return connector{dsn: cfg.DSNWithoutPassword(), password: cfg.Password}
}

// Connect opens one connection for the pool and sets sessionSettingsSQL on it.
// Its errors never carry the password.
func (c connector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := conn.(driver.ExecerContext).ExecContext(ctx, sessionSettingsSQL, nil); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("set up the postgres session: %w", err)
	}
	return conn, nil
}

// open reads the password, parses the connection string and opens one
// connection.
func (c connector) open(ctx context.Context) (driver.Conn, error) {
	pw, err := c.password.Value()
	if err != nil {
		return nil, fmt.Errorf("%s_FILE: %w", c.password.Name(), err)
	}
	pc, err := pq.NewConfig(c.dsn)
	if err != nil {
		return nil, fmt.Errorf("parse the postgres connection string: %w", err)
	}
	pc.Password = pw
	if c.connectTimeout > 0 {
		pc.ConnectTimeout = c.connectTimeout
	}
	pqc, err := pq.NewConnectorConfig(pc)
	if err != nil {
		return nil, fmt.Errorf("build the postgres connector: %w", err)
	}
	pqc.Dialer(NewDialer())
	return pqc.Connect(ctx)
}

// Driver returns the pq driver.
func (connector) Driver() driver.Driver { return &pq.Driver{} }
