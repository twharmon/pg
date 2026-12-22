package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	oidBool   uint32 = 16
	oidInt8   uint32 = 20
	oidInt4   uint32 = 23
	oidText   uint32 = 25
	oidFloat8 uint32 = 701

	sslRequestCode    uint32 = 80877103
	cancelRequestCode uint32 = 80877102

	seedRowCount = 1000
)

type benchRow struct {
	id         int64
	name       string
	hasBio     bool
	bio        string
	score      float64
	active     bool
	textCols   [5][]byte
	binCols    [5][]byte
	nullCols   [5]bool
}

type benchDataset struct {
	rows []benchRow
}

func newBenchDataset(n int) *benchDataset {
	rows := make([]benchRow, n)
	for i := 0; i < n; i++ {
		id := int64(i + 1)
		name := "user_" + strconv.FormatInt(id, 10) + "_bench"
		hasBio := (id % 3) != 0
		bio := ""
		if hasBio {
			bio = "Short profile bio for benchmark user " + strconv.FormatInt(id, 10)
		}
		score := float64(id)*1.25 + 0.5
		active := (id % 2) == 1

		var binID [8]byte
		binary.BigEndian.PutUint64(binID[:], uint64(id))
		var binScore [8]byte
		binary.BigEndian.PutUint64(binScore[:], math.Float64bits(score))
		binActive := []byte{0}
		textActive := []byte("f")
		if active {
			binActive[0] = 1
			textActive = []byte("t")
		}

		r := benchRow{
			id:     id,
			name:   name,
			hasBio: hasBio,
			bio:    bio,
			score:  score,
			active: active,
			textCols: [5][]byte{
				[]byte(strconv.FormatInt(id, 10)),
				[]byte(name),
				[]byte(bio),
				[]byte(strconv.FormatFloat(score, 'g', -1, 64)),
				textActive,
			},
			binCols: [5][]byte{
				binID[:],
				[]byte(name),
				[]byte(bio),
				binScore[:],
				binActive,
			},
			nullCols: [5]bool{false, false, !hasBio, false, false},
		}
		rows[i] = r
	}
	return &benchDataset{rows: rows}
}

func mixRow(id int64, name string, hasBio bool, bio string, score float64, active bool) uint64 {
	const mask uint64 = 0x7fffffffffffffff
	h := uint64(id) * 2654435761
	h ^= uint64(len(name)) * 2246822519
	if hasBio {
		h ^= uint64(len(bio)+1) * 3266489917
	}
	q := uint64(int64(score * 4.0))
	h ^= q * 668265263
	if active {
		h ^= 374761393
	}
	return h & mask
}

// ---------- PostgreSQL v3 wire-protocol mock server ----------

type stmtKind uint8

const (
	stmtOther stmtKind = iota
	stmtSelect1
	stmtSelectOneRow
	stmtSelectManyRows
	stmtUpdate
	stmtBegin
	stmtCommit
	stmtRollback
	stmtNoop
)

type preparedStmt struct {
	sql       string
	kind      stmtKind
	paramOIDs []uint32
}

type colDef struct {
	name     string
	typeOID  uint32
	typeSize int16
}

var benchCols = []colDef{
	{name: "id", typeOID: oidInt8, typeSize: 8},
	{name: "name", typeOID: oidText, typeSize: -1},
	{name: "bio", typeOID: oidText, typeSize: -1},
	{name: "score", typeOID: oidFloat8, typeSize: 8},
	{name: "active", typeOID: oidBool, typeSize: 1},
}

var select1Cols = []colDef{
	{name: "?column?", typeOID: oidInt4, typeSize: 4},
}

func classifySQL(sql string) (stmtKind, []uint32) {
	s := strings.TrimSpace(sql)
	if s == "" || s == ";" {
		return stmtNoop, nil
	}
	if strings.EqualFold(s, "SELECT 1") {
		return stmtSelect1, nil
	}
	if strings.HasPrefix(s, "SELECT id, name, bio, score, active FROM pg_bench_users WHERE id = $1") {
		return stmtSelectOneRow, []uint32{oidInt8}
	}
	if strings.HasPrefix(s, "SELECT id, name, bio, score, active FROM pg_bench_users WHERE id <= $1") {
		return stmtSelectManyRows, []uint32{oidInt8}
	}
	if strings.HasPrefix(s, "UPDATE pg_bench_users SET") {
		return stmtUpdate, []uint32{oidFloat8, oidBool, oidInt8}
	}
	if strings.HasPrefix(s, "BEGIN") {
		return stmtBegin, nil
	}
	if s == "COMMIT" {
		return stmtCommit, nil
	}
	if s == "ROLLBACK" {
		return stmtRollback, nil
	}
	return stmtOther, nil
}

type mockConn struct {
	ds      *benchDataset
	conn    net.Conn
	br      *bufio.Reader
	bw      *bufio.Writer
	buf     []byte
	msg     []byte
	stmts   map[string]preparedStmt
	unnamed preparedStmt

	portalStmt preparedStmt
	portalArg  int64
	portalFmts []int16

	txStatus byte
}

func newMockConn(ds *benchDataset, conn net.Conn) *mockConn {
	return &mockConn{
		ds:       ds,
		conn:     conn,
		br:       bufio.NewReaderSize(conn, 64*1024),
		bw:       bufio.NewWriterSize(conn, 64*1024),
		stmts:    make(map[string]preparedStmt),
		txStatus: 'I',
	}
}

func (mc *mockConn) writeMsg(kind byte, body []byte) {
	var hdr [5]byte
	hdr[0] = kind
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(body)+4))
	_, _ = mc.bw.Write(hdr[:])
	if len(body) > 0 {
		_, _ = mc.bw.Write(body)
	}
}

func (mc *mockConn) writeEmpty(kind byte) {
	var hdr [5]byte
	hdr[0] = kind
	binary.BigEndian.PutUint32(hdr[1:5], 4)
	_, _ = mc.bw.Write(hdr[:])
}

func (mc *mockConn) writeAuthOK() {
	mc.msg = append(mc.msg[:0], 0, 0, 0, 0)
	mc.writeMsg('R', mc.msg)
}

func (mc *mockConn) writeParamStatus(k, v string) {
	mc.msg = mc.msg[:0]
	mc.msg = append(mc.msg, k...)
	mc.msg = append(mc.msg, 0)
	mc.msg = append(mc.msg, v...)
	mc.msg = append(mc.msg, 0)
	mc.writeMsg('S', mc.msg)
}

func (mc *mockConn) writeBackendKey(pid, key int32) {
	mc.msg = mc.msg[:0]
	mc.msg = binary.BigEndian.AppendUint32(mc.msg, uint32(pid))
	mc.msg = binary.BigEndian.AppendUint32(mc.msg, uint32(key))
	mc.writeMsg('K', mc.msg)
}

func (mc *mockConn) writeReady() {
	mc.msg = append(mc.msg[:0], mc.txStatus)
	mc.writeMsg('Z', mc.msg)
}

func (mc *mockConn) writeCmdComplete(tag string) {
	mc.msg = mc.msg[:0]
	mc.msg = append(mc.msg, tag...)
	mc.msg = append(mc.msg, 0)
	mc.writeMsg('C', mc.msg)
}

func (mc *mockConn) writeParamDesc(oids []uint32) {
	mc.msg = mc.msg[:0]
	mc.msg = binary.BigEndian.AppendUint16(mc.msg, uint16(len(oids)))
	for _, oid := range oids {
		mc.msg = binary.BigEndian.AppendUint32(mc.msg, oid)
	}
	mc.writeMsg('t', mc.msg)
}

func (mc *mockConn) writeRowDesc(cols []colDef, fmts []int16) {
	mc.msg = mc.msg[:0]
	mc.msg = binary.BigEndian.AppendUint16(mc.msg, uint16(len(cols)))
	for i, c := range cols {
		var fmtCode int16
		if len(fmts) == 1 {
			fmtCode = fmts[0]
		} else if i < len(fmts) {
			fmtCode = fmts[i]
		}
		mc.msg = append(mc.msg, c.name...)
		mc.msg = append(mc.msg, 0)
		mc.msg = binary.BigEndian.AppendUint32(mc.msg, 16384)
		mc.msg = binary.BigEndian.AppendUint16(mc.msg, uint16(i+1))
		mc.msg = binary.BigEndian.AppendUint32(mc.msg, c.typeOID)
		mc.msg = binary.BigEndian.AppendUint16(mc.msg, uint16(c.typeSize))
		mc.msg = binary.BigEndian.AppendUint32(mc.msg, 0xffffffff)
		mc.msg = binary.BigEndian.AppendUint16(mc.msg, uint16(fmtCode))
	}
	mc.writeMsg('T', mc.msg)
}

func (mc *mockConn) writeBenchRow(r *benchRow, fmts []int16) {
	mc.msg = mc.msg[:0]
	mc.msg = binary.BigEndian.AppendUint16(mc.msg, 5)
	for i := 0; i < 5; i++ {
		if r.nullCols[i] {
			mc.msg = binary.BigEndian.AppendUint32(mc.msg, 0xffffffff)
			continue
		}
		var fmtCode int16
		if len(fmts) == 1 {
			fmtCode = fmts[0]
		} else if i < len(fmts) {
			fmtCode = fmts[i]
		}
		var data []byte
		if fmtCode == 1 {
			data = r.binCols[i]
		} else {
			data = r.textCols[i]
		}
		mc.msg = binary.BigEndian.AppendUint32(mc.msg, uint32(len(data)))
		mc.msg = append(mc.msg, data...)
	}
	mc.writeMsg('D', mc.msg)
}

func (mc *mockConn) writeSelect1Row(fmts []int16) {
	mc.msg = mc.msg[:0]
	mc.msg = binary.BigEndian.AppendUint16(mc.msg, 1)
	var fmtCode int16
	if len(fmts) >= 1 {
		fmtCode = fmts[0]
	}
	if fmtCode == 1 {
		mc.msg = binary.BigEndian.AppendUint32(mc.msg, 4)
		mc.msg = binary.BigEndian.AppendUint32(mc.msg, 1)
	} else {
		mc.msg = binary.BigEndian.AppendUint32(mc.msg, 1)
		mc.msg = append(mc.msg, '1')
	}
	mc.writeMsg('D', mc.msg)
}

func (mc *mockConn) readStartup() (uint32, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(mc.br, lenBuf[:]); err != nil {
		return 0, err
	}
	msgLen := int(binary.BigEndian.Uint32(lenBuf[:]))
	if msgLen < 8 || msgLen > 65536 {
		return 0, fmt.Errorf("bad startup length %d", msgLen)
	}
	if cap(mc.buf) < msgLen-4 {
		mc.buf = make([]byte, msgLen-4)
	} else {
		mc.buf = mc.buf[:msgLen-4]
	}
	if _, err := io.ReadFull(mc.br, mc.buf); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(mc.buf[:4]), nil
}

func (mc *mockConn) readMessage() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(mc.br, hdr[:]); err != nil {
		return 0, nil, err
	}
	kind := hdr[0]
	msgLen := int(binary.BigEndian.Uint32(hdr[1:5]))
	if msgLen < 4 || msgLen > 64*1024*1024 {
		return 0, nil, fmt.Errorf("bad message length %d", msgLen)
	}
	n := msgLen - 4
	if n == 0 {
		return kind, nil, nil
	}
	if cap(mc.buf) < n {
		mc.buf = make([]byte, n)
	} else {
		mc.buf = mc.buf[:n]
	}
	if _, err := io.ReadFull(mc.br, mc.buf); err != nil {
		return 0, nil, err
	}
	return kind, mc.buf, nil
}

func readCString(data []byte, pos int) (string, int, bool) {
	for i := pos; i < len(data); i++ {
		if data[i] == 0 {
			return string(data[pos:i]), i + 1, true
		}
	}
	return "", pos, false
}

func decodeIntParam(data []byte, fmtCode int16) int64 {
	if fmtCode == 1 {
		switch len(data) {
		case 8:
			return int64(binary.BigEndian.Uint64(data))
		case 4:
			return int64(int32(binary.BigEndian.Uint32(data)))
		case 2:
			return int64(int16(binary.BigEndian.Uint16(data)))
		}
	}
	v, err := strconv.ParseInt(string(data), 10, 64)
	if err != nil {
		return 0
	}
	return v
}

func (mc *mockConn) lookupStmt(name string) preparedStmt {
	if name == "" {
		return mc.unnamed
	}
	return mc.stmts[name]
}

func (mc *mockConn) describeCols(st preparedStmt) []colDef {
	switch st.kind {
	case stmtSelect1:
		return select1Cols
	case stmtSelectOneRow, stmtSelectManyRows:
		return benchCols
	default:
		return nil
	}
}

func (mc *mockConn) serve(pid int32) {
	defer mc.conn.Close()

	code, err := mc.readStartup()
	if err != nil || code == cancelRequestCode {
		return
	}
	if code == sslRequestCode {
		_ = mc.bw.WriteByte('N')
		if err := mc.bw.Flush(); err != nil {
			return
		}
		code, err = mc.readStartup()
		if err != nil || code == cancelRequestCode {
			return
		}
	}

	mc.writeAuthOK()
	mc.writeParamStatus("server_version", "18.1")
	mc.writeParamStatus("client_encoding", "UTF8")
	mc.writeParamStatus("standard_conforming_strings", "on")
	mc.writeParamStatus("integer_datetimes", "on")
	mc.writeParamStatus("TimeZone", "UTC")
	mc.writeBackendKey(pid, 4242)
	mc.writeReady()
	if err := mc.bw.Flush(); err != nil {
		return
	}

	for {
		kind, payload, err := mc.readMessage()
		if err != nil {
			return
		}
		switch kind {
		case 'X': // Terminate
			return
		case 'P': // Parse
			name, pos, ok := readCString(payload, 0)
			if !ok {
				return
			}
			sql, _, ok := readCString(payload, pos)
			if !ok {
				return
			}
			sk, oids := classifySQL(sql)
			st := preparedStmt{sql: sql, kind: sk, paramOIDs: oids}
			if name == "" {
				mc.unnamed = st
			} else {
				mc.stmts[name] = st
			}
			mc.writeEmpty('1') // ParseComplete
		case 'B': // Bind
			_, pos, ok := readCString(payload, 0) // portal
			if !ok {
				return
			}
			stmtName, pos, ok := readCString(payload, pos)
			if !ok || pos+2 > len(payload) {
				return
			}
			st := mc.lookupStmt(stmtName)
			mc.portalStmt = st
			mc.portalArg = 0

			nParamFmts := int(binary.BigEndian.Uint16(payload[pos : pos+2]))
			pos += 2
			if pos+2*nParamFmts+2 > len(payload) {
				return
			}
			var pfmt0 int16
			if nParamFmts >= 1 {
				pfmt0 = int16(binary.BigEndian.Uint16(payload[pos : pos+2]))
			}
			pos += 2 * nParamFmts

			nParams := int(binary.BigEndian.Uint16(payload[pos : pos+2]))
			pos += 2
			for i := 0; i < nParams; i++ {
				if pos+4 > len(payload) {
					return
				}
				plen := int(int32(binary.BigEndian.Uint32(payload[pos : pos+4])))
				pos += 4
				if plen < 0 {
					continue
				}
				if pos+plen > len(payload) {
					return
				}
				if i == 0 && (st.kind == stmtSelectOneRow || st.kind == stmtSelectManyRows) {
					mc.portalArg = decodeIntParam(payload[pos:pos+plen], pfmt0)
				}
				pos += plen
			}

			if pos+2 > len(payload) {
				return
			}
			nResFmts := int(binary.BigEndian.Uint16(payload[pos : pos+2]))
			pos += 2
			if cap(mc.portalFmts) < nResFmts {
				mc.portalFmts = make([]int16, nResFmts)
			} else {
				mc.portalFmts = mc.portalFmts[:nResFmts]
			}
			for i := 0; i < nResFmts; i++ {
				if pos+2 > len(payload) {
					return
				}
				mc.portalFmts[i] = int16(binary.BigEndian.Uint16(payload[pos : pos+2]))
				pos += 2
			}
			mc.writeEmpty('2') // BindComplete
		case 'D': // Describe
			if len(payload) < 2 {
				return
			}
			target := payload[0]
			name, _, ok := readCString(payload, 1)
			if !ok {
				return
			}
			if target == 'S' {
				st := mc.lookupStmt(name)
				mc.writeParamDesc(st.paramOIDs)
				cols := mc.describeCols(st)
				if cols == nil {
					mc.writeEmpty('n') // NoData
				} else {
					mc.writeRowDesc(cols, nil)
				}
			} else {
				cols := mc.describeCols(mc.portalStmt)
				if cols == nil {
					mc.writeEmpty('n')
				} else {
					mc.writeRowDesc(cols, mc.portalFmts)
				}
			}
		case 'E': // Execute
			switch mc.portalStmt.kind {
			case stmtNoop:
				mc.writeEmpty('I')
			case stmtSelect1:
				mc.writeSelect1Row(mc.portalFmts)
				mc.writeCmdComplete("SELECT 1")
			case stmtSelectOneRow:
				id := mc.portalArg
				if id >= 1 && int(id) <= len(mc.ds.rows) {
					mc.writeBenchRow(&mc.ds.rows[id-1], mc.portalFmts)
					mc.writeCmdComplete("SELECT 1")
				} else {
					mc.writeCmdComplete("SELECT 0")
				}
			case stmtSelectManyRows:
				limit := int(mc.portalArg)
				if limit < 0 {
					limit = 0
				}
				if limit > len(mc.ds.rows) {
					limit = len(mc.ds.rows)
				}
				for i := 0; i < limit; i++ {
					mc.writeBenchRow(&mc.ds.rows[i], mc.portalFmts)
				}
				mc.writeCmdComplete("SELECT " + strconv.Itoa(limit))
			case stmtUpdate:
				mc.writeCmdComplete("UPDATE 1")
			case stmtBegin:
				mc.txStatus = 'T'
				mc.writeCmdComplete("BEGIN")
			case stmtCommit:
				mc.txStatus = 'I'
				mc.writeCmdComplete("COMMIT")
			case stmtRollback:
				mc.txStatus = 'I'
				mc.writeCmdComplete("ROLLBACK")
			default:
				mc.writeCmdComplete("SELECT 0")
			}
		case 'C': // Close
			if len(payload) < 2 {
				return
			}
			target := payload[0]
			name, _, ok := readCString(payload, 1)
			if !ok {
				return
			}
			if target == 'S' {
				if name == "" {
					mc.unnamed = preparedStmt{}
				} else {
					delete(mc.stmts, name)
				}
			}
			mc.writeEmpty('3') // CloseComplete
		case 'H': // Flush
			if err := mc.bw.Flush(); err != nil {
				return
			}
		case 'S': // Sync
			mc.writeReady()
			if err := mc.bw.Flush(); err != nil {
				return
			}
		case 'Q': // Simple Query (used by pgx.Conn.Ping(";") and DDL/seed)
			sql, _, ok := readCString(payload, 0)
			if !ok {
				return
			}
			sk, _ := classifySQL(sql)
			switch sk {
			case stmtNoop:
				mc.writeEmpty('I')
			case stmtSelect1:
				mc.writeRowDesc(select1Cols, nil)
				mc.writeSelect1Row(nil)
				mc.writeCmdComplete("SELECT 1")
			case stmtBegin:
				mc.txStatus = 'T'
				mc.writeCmdComplete("BEGIN")
			case stmtCommit:
				mc.txStatus = 'I'
				mc.writeCmdComplete("COMMIT")
			case stmtRollback:
				mc.txStatus = 'I'
				mc.writeCmdComplete("ROLLBACK")
			default:
				mc.writeCmdComplete("SELECT 0")
			}
			mc.writeReady()
			if err := mc.bw.Flush(); err != nil {
				return
			}
		}
	}
}

func runServer(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer ln.Close()

	ds := newBenchDataset(seedRowCount)
	port := ln.Addr().(*net.TCPAddr).Port
	fmt.Printf("PORT=%d\n", port)
	_ = os.Stdout.Sync()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		_ = ln.Close()
	}()

	var pid int32 = 100
	for {
		conn, err := ln.Accept()
		if err != nil {
			return nil
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		pid++
		mc := newMockConn(ds, conn)
		go mc.serve(pid)
	}
}

// ---------- Benchmark client ----------

type benchResult struct {
	Case      string  `json:"case"`
	Driver    string  `json:"driver"`
	Iters     int     `json:"iters"`
	TotalOps  int     `json:"total_ops"`
	ElapsedNS int64   `json:"elapsed_ns"`
	OpsPerSec float64 `json:"ops_per_sec"`
	NSPerOp   int64   `json:"ns_per_op"`
	P50US     float64 `json:"p50_us"`
	P99US     float64 `json:"p99_us"`
	Checksum  uint64  `json:"checksum"`
}

func emitResult(name, driver string, iters, totalOps int, elapsedNS int64, lats []int64, checksum uint64) {
	slices.Sort(lats)
	var p50, p99 float64
	if len(lats) > 0 {
		p50 = float64(lats[(len(lats)*50)/100]) / 1000.0
		idx99 := (len(lats) * 99) / 100
		if idx99 >= len(lats) {
			idx99 = len(lats) - 1
		}
		p99 = float64(lats[idx99]) / 1000.0
	}
	ops := float64(totalOps) * 1e9 / float64(elapsedNS)
	res := benchResult{
		Case:      name,
		Driver:    driver,
		Iters:     iters,
		TotalOps:  totalOps,
		ElapsedNS: elapsedNS,
		OpsPerSec: ops,
		NSPerOp:   elapsedNS / int64(totalOps),
		P50US:     p50,
		P99US:     p99,
		Checksum:  checksum & 0x7fffffffffffffff,
	}
	b, _ := json.Marshal(res)
	fmt.Println(string(b))
}

const (
	sqlUpdate     = "UPDATE pg_bench_users SET score = $1, active = $2 WHERE id = $3"
	sqlSelect1    = "SELECT id, name, bio, score, active FROM pg_bench_users WHERE id = $1"
	sqlSelectMany = "SELECT id, name, bio, score, active FROM pg_bench_users WHERE id <= $1 ORDER BY id"
)

func scanRowsChecksum(rows pgx.Rows) (uint64, int, error) {
	var sum uint64
	count := 0
	for rows.Next() {
		var id int64
		var name string
		var bio *string
		var score float64
		var active bool
		if err := rows.Scan(&id, &name, &bio, &score, &active); err != nil {
			return 0, 0, err
		}
		hasBio := bio != nil
		bioStr := ""
		if hasBio {
			bioStr = *bio
		}
		sum = (sum + mixRow(id, name, hasBio, bioStr, score, active)) & 0x7fffffffffffffff
		count++
	}
	if err := rows.Err(); err != nil {
		return 0, 0, err
	}
	return sum, count, nil
}

func buildConnConfig(host string, port int, user, password, db, sslmode, mode string) (*pgx.ConnConfig, error) {
	u := url.URL{
		Scheme: "postgres",
		Host:   net.JoinHostPort(host, strconv.Itoa(port)),
		Path:   "/" + db,
	}
	if user != "" {
		if password != "" {
			u.User = url.UserPassword(user, password)
		} else {
			u.User = url.User(user)
		}
	}
	q := u.Query()
	q.Set("sslmode", sslmode)
	u.RawQuery = q.Encode()

	cfg, err := pgx.ParseConfig(u.String())
	if err != nil {
		return nil, err
	}
	if mode == "exec" {
		cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
		cfg.StatementCacheCapacity = 0
		cfg.DescriptionCacheCapacity = 0
	} else {
		cfg.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
	}
	return cfg, nil
}

func seedDatabase(ctx context.Context, cfg *pgx.ConnConfig) error {
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	_, err = conn.Exec(ctx, `DROP TABLE IF EXISTS pg_bench_users`)
	if err != nil {
		return err
	}
	_, err = conn.Exec(ctx, `CREATE TABLE pg_bench_users (
		id BIGINT PRIMARY KEY,
		name TEXT NOT NULL,
		bio TEXT,
		score DOUBLE PRECISION NOT NULL,
		active BOOLEAN NOT NULL
	)`)
	if err != nil {
		return err
	}
	ds := newBenchDataset(seedRowCount)
	rows := make([][]any, len(ds.rows))
	for i, r := range ds.rows {
		var bio any
		if r.hasBio {
			bio = r.bio
		}
		rows[i] = []any{r.id, r.name, bio, r.score, r.active}
	}
	_, err = conn.CopyFrom(ctx, pgx.Identifier{"pg_bench_users"}, []string{"id", "name", "bio", "score", "active"}, pgx.CopyFromRows(rows))
	return err
}

func runPoolCase(ctx context.Context, name, driver string, poolCfg *pgxpool.Config, workers, itersPerWorker, warmup int) error {
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return err
	}
	defer pool.Close()

	// Pre-warm pool connections cleanly.
	warmConns := make([]*pgxpool.Conn, 0, poolCfg.MaxConns)
	for i := int32(0); i < poolCfg.MaxConns; i++ {
		c, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}
		warmConns = append(warmConns, c)
	}
	for _, c := range warmConns {
		c.Release()
	}

	for i := 0; i < warmup; i++ {
		rows, err := pool.Query(ctx, sqlSelect1, int64(i%seedRowCount+1))
		if err != nil {
			return err
		}
		if _, _, err := scanRowsChecksum(rows); err != nil {
			return err
		}
	}

	perWorkerLats := make([][]int64, workers)
	perWorkerSum := make([]uint64, workers)
	errCh := make(chan error, workers)

	var ready sync.WaitGroup
	start := make(chan struct{})
	var wg sync.WaitGroup
	ready.Add(workers)
	wg.Add(workers)

	for w := 0; w < workers; w++ {
		perWorkerLats[w] = make([]int64, itersPerWorker)
		go func(wid int) {
			defer wg.Done()
			lats := perWorkerLats[wid]
			var sum uint64
			ready.Done()
			<-start
			for i := 0; i < itersPerWorker; i++ {
				id := int64((wid*itersPerWorker+i)%seedRowCount + 1)
				t0 := time.Now()
				rows, err := pool.Query(ctx, sqlSelect1, id)
				if err != nil {
					errCh <- err
					return
				}
				h, _, err := scanRowsChecksum(rows)
				if err != nil {
					errCh <- err
					return
				}
				lats[i] = time.Since(t0).Nanoseconds()
				sum = (sum + h) & 0x7fffffffffffffff
			}
			perWorkerSum[wid] = sum
		}(w)
	}

	ready.Wait()
	tStart := time.Now()
	close(start)
	wg.Wait()
	elapsed := time.Since(tStart).Nanoseconds()

	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}

	allLats := make([]int64, 0, workers*itersPerWorker)
	var totalSum uint64
	for w := 0; w < workers; w++ {
		allLats = append(allLats, perWorkerLats[w]...)
		totalSum = (totalSum + perWorkerSum[w]) & 0x7fffffffffffffff
	}
	emitResult(name, driver, itersPerWorker, workers*itersPerWorker, elapsed, allLats, totalSum)
	return nil
}

func runSingle(name, driver string, iters, warmup int, step func(int) (uint64, error)) error {
	for i := 0; i < warmup; i++ {
		if _, err := step(i); err != nil {
			return err
		}
	}
	lats := make([]int64, iters)
	var sum uint64
	tStart := time.Now()
	for i := 0; i < iters; i++ {
		t0 := time.Now()
		h, err := step(i)
		if err != nil {
			return err
		}
		lats[i] = time.Since(t0).Nanoseconds()
		sum = (sum + h) & 0x7fffffffffffffff
	}
	elapsed := time.Since(tStart).Nanoseconds()
	emitResult(name, driver, iters, iters, elapsed, lats, sum)
	return nil
}

func wantCase(filter map[string]bool, name string) bool {
	return len(filter) == 0 || filter[name]
}

func main() {
	server := flag.Bool("server", false, "run PG v3 mock wire server")
	listenAddr := flag.String("listen", "127.0.0.1:0", "listen address in server mode")
	host := flag.String("host", "127.0.0.1", "PostgreSQL host")
	port := flag.Int("port", 5432, "PostgreSQL port")
	user := flag.String("user", "postgres", "PostgreSQL user")
	password := flag.String("password", "", "PostgreSQL password")
	database := flag.String("database", "postgres", "PostgreSQL database")
	sslmode := flag.String("sslmode", "disable", "SSL mode")
	mode := flag.String("mode", "exec", "pgx mode: exec (QueryExecModeExec) or default (QueryExecModeCacheStatement)")
	iters := flag.Int("iters", 2000, "base iteration count")
	warmup := flag.Int("warmup", 100, "warmup iterations")
	poolMax := flag.Int("pool-max", 8, "max pool connections")
	cases := flag.String("cases", "all", "comma-separated cases or 'all'")
	seed := flag.Bool("seed", false, "drop, create, and seed pg_bench_users table then exit")
	flag.Parse()

	if *server {
		if err := runServer(*listenAddr); err != nil {
			fmt.Fprintf(os.Stderr, "server error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	ctx := context.Background()
	cfg, err := buildConnConfig(*host, *port, *user, *password, *database, *sslmode, *mode)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}

	if *seed {
		if err := seedDatabase(ctx, cfg); err != nil {
			fmt.Fprintf(os.Stderr, "seed error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	filter := make(map[string]bool)
	if *cases != "" && *cases != "all" {
		for _, c := range strings.Split(*cases, ",") {
			filter[strings.TrimSpace(c)] = true
		}
	}

	driver := "pgx-" + *mode
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect error: %v\n", err)
		os.Exit(1)
	}
	defer conn.Close(ctx)

	if wantCase(filter, "ping") {
		if err := runSingle("ping", driver, *iters, *warmup, func(i int) (uint64, error) {
			return 1, conn.Ping(ctx)
		}); err != nil {
			fmt.Fprintf(os.Stderr, "ping error: %v\n", err)
			os.Exit(1)
		}
	}

	if wantCase(filter, "exec_update") {
		if err := runSingle("exec_update", driver, *iters, *warmup, func(i int) (uint64, error) {
			id := int64(i%seedRowCount + 1)
			score := float64(id)*1.25 + 0.5
			tag, err := conn.Exec(ctx, sqlUpdate, score, (id%2) == 1, id)
			if err != nil {
				return 0, err
			}
			return uint64(tag.RowsAffected()), nil
		}); err != nil {
			fmt.Fprintf(os.Stderr, "exec_update error: %v\n", err)
			os.Exit(1)
		}
	}

	if wantCase(filter, "query_1row") {
		if err := runSingle("query_1row", driver, *iters, *warmup, func(i int) (uint64, error) {
			rows, err := conn.Query(ctx, sqlSelect1, int64(i%seedRowCount+1))
			if err != nil {
				return 0, err
			}
			h, _, err := scanRowsChecksum(rows)
			return h, err
		}); err != nil {
			fmt.Fprintf(os.Stderr, "query_1row error: %v\n", err)
			os.Exit(1)
		}
	}

	if wantCase(filter, "prep_1row") {
		if _, err := conn.Prepare(ctx, "bench_sel1", sqlSelect1); err != nil {
			fmt.Fprintf(os.Stderr, "prepare sel1 error: %v\n", err)
			os.Exit(1)
		}
		if err := runSingle("prep_1row", driver, *iters, *warmup, func(i int) (uint64, error) {
			rows, err := conn.Query(ctx, "bench_sel1", int64(i%seedRowCount+1))
			if err != nil {
				return 0, err
			}
			h, _, err := scanRowsChecksum(rows)
			return h, err
		}); err != nil {
			fmt.Fprintf(os.Stderr, "prep_1row error: %v\n", err)
			os.Exit(1)
		}
	}

	manyIters := max(200, *iters/5)
	if wantCase(filter, "query_100rows") {
		if err := runSingle("query_100rows", driver, manyIters, min(*warmup, 20), func(i int) (uint64, error) {
			rows, err := conn.Query(ctx, sqlSelectMany, int64(100))
			if err != nil {
				return 0, err
			}
			h, _, err := scanRowsChecksum(rows)
			return h, err
		}); err != nil {
			fmt.Fprintf(os.Stderr, "query_100rows error: %v\n", err)
			os.Exit(1)
		}
	}

	if wantCase(filter, "prep_100rows") || wantCase(filter, "prep_1000rows") {
		if _, err := conn.Prepare(ctx, "bench_sel_many", sqlSelectMany); err != nil {
			fmt.Fprintf(os.Stderr, "prepare sel_many error: %v\n", err)
			os.Exit(1)
		}
	}

	if wantCase(filter, "prep_100rows") {
		if err := runSingle("prep_100rows", driver, manyIters, min(*warmup, 20), func(i int) (uint64, error) {
			rows, err := conn.Query(ctx, "bench_sel_many", int64(100))
			if err != nil {
				return 0, err
			}
			h, _, err := scanRowsChecksum(rows)
			return h, err
		}); err != nil {
			fmt.Fprintf(os.Stderr, "prep_100rows error: %v\n", err)
			os.Exit(1)
		}
	}

	bigIters := max(100, *iters/10)
	if wantCase(filter, "prep_1000rows") {
		if err := runSingle("prep_1000rows", driver, bigIters, min(*warmup, 10), func(i int) (uint64, error) {
			rows, err := conn.Query(ctx, "bench_sel_many", int64(1000))
			if err != nil {
				return 0, err
			}
			h, _, err := scanRowsChecksum(rows)
			return h, err
		}); err != nil {
			fmt.Fprintf(os.Stderr, "prep_1000rows error: %v\n", err)
			os.Exit(1)
		}
	}

	if wantCase(filter, "tx_exec") {
		txIters := max(200, *iters/2)
		if err := runSingle("tx_exec", driver, txIters, min(*warmup, 50), func(i int) (uint64, error) {
			tx, err := conn.Begin(ctx)
			if err != nil {
				return 0, err
			}
			id := int64(i%seedRowCount + 1)
			score := float64(id)*1.25 + 0.5
			tag, err := tx.Exec(ctx, sqlUpdate, score, (id%2) == 1, id)
			if err != nil {
				_ = tx.Rollback(ctx)
				return 0, err
			}
			if err := tx.Commit(ctx); err != nil {
				return 0, err
			}
			return uint64(tag.RowsAffected()), nil
		}); err != nil {
			fmt.Fprintf(os.Stderr, "tx_exec error: %v\n", err)
			os.Exit(1)
		}
	}

	if wantCase(filter, "pool_1row_c1") || wantCase(filter, "pool_1row_c8") || wantCase(filter, "pool_1row_c32") {
		poolCfg, err := pgxpool.ParseConfig(cfg.ConnString())
		if err != nil {
			fmt.Fprintf(os.Stderr, "pool config error: %v\n", err)
			os.Exit(1)
		}
		poolCfg.MaxConns = int32(*poolMax)
		poolCfg.MinConns = int32(*poolMax)
		poolCfg.ConnConfig.DefaultQueryExecMode = cfg.DefaultQueryExecMode
		poolCfg.ConnConfig.StatementCacheCapacity = cfg.StatementCacheCapacity
		poolCfg.ConnConfig.DescriptionCacheCapacity = cfg.DescriptionCacheCapacity

		if wantCase(filter, "pool_1row_c1") {
			if err := runPoolCase(ctx, "pool_1row_c1", driver, poolCfg, 1, *iters, *warmup); err != nil {
				fmt.Fprintf(os.Stderr, "pool_1row_c1 error: %v\n", err)
				os.Exit(1)
			}
		}
		if wantCase(filter, "pool_1row_c8") {
			if err := runPoolCase(ctx, "pool_1row_c8", driver, poolCfg, 8, max(200, *iters/2), min(*warmup, 50)); err != nil {
				fmt.Fprintf(os.Stderr, "pool_1row_c8 error: %v\n", err)
				os.Exit(1)
			}
		}
		if wantCase(filter, "pool_1row_c32") {
			if err := runPoolCase(ctx, "pool_1row_c32", driver, poolCfg, 32, max(100, *iters/8), min(*warmup, 50)); err != nil {
				fmt.Fprintf(os.Stderr, "pool_1row_c32 error: %v\n", err)
				os.Exit(1)
			}
		}
	}

	if wantCase(filter, "connect_close") {
		ccIters := max(50, min(300, *iters/10))
		if err := runSingle("connect_close", driver, ccIters, 5, func(i int) (uint64, error) {
			c, err := pgx.ConnectConfig(ctx, cfg)
			if err != nil {
				return 0, err
			}
			if err := c.Close(ctx); err != nil {
				return 0, err
			}
			return 1, nil
		}); err != nil {
			fmt.Fprintf(os.Stderr, "connect_close error: %v\n", err)
			os.Exit(1)
		}
	}
}
