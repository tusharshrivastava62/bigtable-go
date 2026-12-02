package main_test

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/tusharshrivastava62/bigtable-go/internal/client"
	"github.com/tusharshrivastava62/bigtable-go/internal/lockservice"
	"github.com/tusharshrivastava62/bigtable-go/internal/master"
	"github.com/tusharshrivastava62/bigtable-go/internal/metadata"
	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

var (
	buildOnce sync.Once
	binPath   string
	buildErr  error
)

// binary builds the command once per test run.
func binary(t *testing.T) string {
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "bigtable-bin")
		if err != nil {
			buildErr = err
			return
		}
		binPath = filepath.Join(dir, "bigtable")
		out, err := exec.Command("go", "build", "-o", binPath, ".").CombinedOutput()
		if err != nil {
			buildErr = fmt.Errorf("go build: %v\n%s", err, out)
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return binPath
}

type proc struct {
	cmd    *exec.Cmd
	role   string
	addr   string
	id     string
	stderr *strings.Builder
}

// start runs the binary and waits for its ready line.
func start(t *testing.T, args ...string) *proc {
	t.Helper()
	cmd := exec.Command(binary(t), args...)
	stderr := &strings.Builder{}
	cmd.Stderr = stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &proc{cmd: cmd, stderr: stderr}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })

	line := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(out)
		if sc.Scan() {
			line <- sc.Text()
		}
		close(line)
		for sc.Scan() {
		}
	}()
	select {
	case l, ok := <-line:
		if !ok {
			t.Fatalf("%s exited before it was ready:\n%s", args[0], stderr.String())
		}
		f := strings.Fields(l)
		if len(f) < 3 || f[0] != "ready" {
			t.Fatalf("unexpected first line %q", l)
		}
		p.role, p.addr = f[1], f[2]
		for _, x := range f[3:] {
			if v, ok := strings.CutPrefix(x, "id="); ok {
				p.id = v
			}
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("%s was not ready in time:\n%s", args[0], stderr.String())
	}
	return p
}

func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

type realCluster struct {
	t       *testing.T
	lock    *lockservice.FailoverStore
	servers []*proc
	master  *proc
	client  *client.Client
	data    string
}

func startCluster(t *testing.T, servers int) *realCluster {
	t.Helper()
	data := t.TempDir()
	lockProc := start(t, "lockservice", "-listen", "127.0.0.1:0")
	lock, err := lockservice.NewRemoteStore([]string{lockProc.addr})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lock.Close() })
	rc := &realCluster{t: t, lock: lock, data: data}
	ttl := "1s"
	for i := 0; i < servers; i++ {
		rc.servers = append(rc.servers, start(t, "tabletserver", "-lock", lockProc.addr, "-data", data, "-ttl", ttl,
			"-log-segment-bytes", "16384"))
	}
	rc.master = start(t, "master", "-lock", lockProc.addr, "-data", data, "-ttl", ttl)
	rc.client = client.New(lock, client.Options{})
	t.Cleanup(func() { rc.client.Close() })

	eventually(t, 20*time.Second, "the master to publish itself", func() bool {
		_, err := lock.Get(context.Background(), metadata.MasterInfoPath)
		return err == nil
	})
	return rc
}

func (rc *realCluster) createTable(name string, splits ...string) {
	rc.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var last error
	for ctx.Err() == nil {
		mc, closeConn, err := master.Connect(ctx, rc.lock)
		if err == nil {
			_, err = mc.CreateTable(ctx, &pb.CreateTableRequest{
				Table: name, SplitRows: splits,
				Families: []*pb.ColumnFamilySpec{{Name: "f"}},
			})
			closeConn()
			if err == nil {
				return
			}
		}
		last = err
		time.Sleep(50 * time.Millisecond)
	}
	rc.t.Fatalf("CreateTable: %v", last)
}

// serving returns the processes among the tablet servers that serve a tablet
// matching match.
func (rc *realCluster) serving(match func(*pb.TabletRange) bool) *proc {
	for _, p := range rc.servers {
		conn, err := grpc.NewClient(p.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := pb.NewTabletServerClient(conn).ListTablets(ctx, &pb.ListTabletsRequest{})
		cancel()
		conn.Close()
		if err != nil {
			continue
		}
		for _, r := range resp.Tablets {
			if match(r) {
				return p
			}
		}
	}
	return nil
}

func set(v string) []tablet.Mutation { return []tablet.Mutation{tablet.Set("f", "q", []byte(v))} }

// runLoad writes rows from several goroutines until stop is closed, recording
// every acknowledged write.
func runLoad(t *testing.T, cl *client.Client, table string, writers int, stop <-chan struct{}) (acked func() map[string]string, wait func()) {
	var mu sync.Mutex
	got := map[string]string{}
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				row := fmt.Sprintf("%c%d-%05d", 'a'+rune((w*9+i)%26), w, i)
				val := fmt.Sprintf("%d/%d/%s", w, i, strings.Repeat("x", 200))
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				_, err := cl.Mutate(ctx, table, row, set(val))
				cancel()
				if err == nil {
					mu.Lock()
					got[row] = val
					mu.Unlock()
				}
			}
		}(w)
	}
	return func() map[string]string {
			mu.Lock()
			defer mu.Unlock()
			out := make(map[string]string, len(got))
			for k, v := range got {
				out[k] = v
			}
			return out
		}, func() {
			wg.Wait()
		}
}

func checkAll(t *testing.T, rc *realCluster, table string, want map[string]string) {
	t.Helper()
	fresh := client.New(rc.lock, client.Options{})
	defer fresh.Close()
	missing := 0
	for row, v := range want {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		cs, err := fresh.Read(ctx, table, row, tablet.ReadOptions{})
		cancel()
		if err != nil || len(cs) != 1 || string(cs[0].Value) != v {
			missing++
		}
	}
	if missing != 0 {
		t.Errorf("%d of %d acknowledged writes are missing or wrong after the kill", missing, len(want))
	}
}

// ---------------------------------------------------------------------------

// kill -9 a tablet server while writers are running. Every acknowledged write must
// survive, and the dead server's tablets must come back.
func TestSIGKILLATabletServerUnderLoad(t *testing.T) {
	rc := startCluster(t, 3)
	rc.createTable("t")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Warm the tablet and find its server.
	if _, err := rc.client.Mutate(ctx, "t", "warmup", set("x")); err != nil {
		t.Fatal(err)
	}
	victim := rc.serving(func(r *pb.TabletRange) bool { return r.Table == "t" })
	if victim == nil {
		t.Fatal("no server serves the table")
	}

	stop := make(chan struct{})
	acked, wait := runLoad(t, rc.client, "t", 4, stop)
	time.Sleep(1500 * time.Millisecond) // load is flowing; the commit log has rolled over a few times
	before := len(acked())
	if before < 50 {
		t.Fatalf("only %d writes before the kill; the load is not running", before)
	}

	killedAt := time.Now()
	if err := victim.cmd.Process.Kill(); err != nil { // SIGKILL
		t.Fatal(err)
	}
	victim.cmd.Wait()

	// How long until a write to the dead server's tablet succeeds again?
	var recovered time.Duration
	probe := client.New(rc.lock, client.Options{AttemptTimeout: 500 * time.Millisecond, MaxAttempts: 2})
	defer probe.Close()
	eventually(t, 30*time.Second, "a write to the dead server's tablet to succeed", func() bool {
		pctx, pcancel := context.WithTimeout(context.Background(), time.Second)
		defer pcancel()
		if _, err := probe.Mutate(pctx, "t", "probe", set("alive")); err == nil {
			recovered = time.Since(killedAt)
			return true
		}
		return false
	})
	t.Logf("kill -9 to the first successful write: %v (%d writes had been acknowledged)", recovered.Round(time.Millisecond), before)

	time.Sleep(500 * time.Millisecond) // keep writing through and after the recovery
	close(stop)
	wait()
	want := acked()
	if len(want) <= before {
		t.Errorf("no writes were acknowledged after the recovery (%d total, %d before)", len(want), before)
	}
	checkAll(t, rc, "t", want)
	if recovered > 20*time.Second {
		t.Errorf("recovery took %v", recovered)
	}
}

// The server holding the root tablet is the worst one to lose.
func TestSIGKILLTheServerHoldingTheRootTablet(t *testing.T) {
	rc := startCluster(t, 3)
	rc.createTable("t", "h", "p")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rc.client.Mutate(ctx, "t", "a", set("x"))

	victim := rc.serving(func(r *pb.TabletRange) bool { return r.Table == metadata.MetadataTable && r.StartRow == "" })
	if victim == nil {
		t.Fatal("no server holds the root tablet")
	}
	stop := make(chan struct{})
	acked, wait := runLoad(t, rc.client, "t", 4, stop)
	time.Sleep(1500 * time.Millisecond)
	before := len(acked())

	killedAt := time.Now()
	victim.cmd.Process.Kill()
	victim.cmd.Wait()

	fresh := client.New(rc.lock, client.Options{})
	defer fresh.Close()
	var recovered time.Duration
	eventually(t, 40*time.Second, "lookups through the root tablet to work again", func() bool {
		rctx, rcancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer rcancel()
		if _, err := fresh.Read(rctx, "t", "a", tablet.ReadOptions{}); err == nil {
			recovered = time.Since(killedAt)
			return true
		}
		return false
	})
	t.Logf("kill -9 of the root tablet's server to a successful cold lookup: %v", recovered.Round(time.Millisecond))
	time.Sleep(500 * time.Millisecond)
	close(stop)
	wait()
	want := acked()
	if len(want) <= before {
		t.Errorf("no writes were acknowledged after the recovery (%d total, %d before)", len(want), before)
	}
	checkAll(t, rc, "t", want)
}

// Clean shutdown on SIGTERM flushes everything.
func TestSIGTERMStopsAServerCleanly(t *testing.T) {
	rc := startCluster(t, 3)
	rc.createTable("t")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	want := map[string]string{}
	for i := 0; i < 100; i++ {
		row, v := fmt.Sprintf("r%04d", i), fmt.Sprintf("v%d", i)
		if _, err := rc.client.Mutate(ctx, "t", row, set(v)); err != nil {
			t.Fatal(err)
		}
		want[row] = v
	}
	victim := rc.serving(func(r *pb.TabletRange) bool { return r.Table == "t" })
	begin := time.Now()
	victim.cmd.Process.Signal(os.Interrupt)
	done := make(chan error, 1)
	go func() { done <- victim.cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("exit: %v\n%s", err, victim.stderr.String())
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the server did not stop")
	}
	t.Logf("clean stop took %v", time.Since(begin).Round(time.Millisecond))
	checkAll(t, rc, "t", want)
}
