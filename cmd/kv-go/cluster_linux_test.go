// Essais de coupure du cluster (V2.3) sur trois VRAIS kv-go : trois processus, de vrais fichiers, de vraies
// sockets. On les tue (kill -9), on les gèle (SIGSTOP) et on coupe leur réseau pendant que des clients écrivent.
// Les cas rares sont cherchés ailleurs, par les milliers de scénarios rejouables de internal/raft.
// Linux seulement : Windows n'a pas ces signaux.
package main

import (
	"bufio"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const testPassword = "mot-de-passe-de-test"

// TestMain : relancé avec KVGO_NOEUD, ce programme de test EST kv-go. Pas besoin de le compiler à part, et -race
// surveille aussi les trois nœuds.
func TestMain(m *testing.M) {
	if os.Getenv("KVGO_NOEUD") != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

// cluster : trois nœuds, numérotés de 0 à 2 ici (de 1 à 3 pour kv-go).
type cluster struct {
	t     *testing.T
	dir   string
	addrs [3]string
	procs [3]*exec.Cmd
	links [3][3]*link // links[i][j] : le passage que i prend pour joindre j
}

// newCluster lance les count premiers nœuds sur trois. Chacun joint les autres à travers un link, qu'on peut couper.
func newCluster(t *testing.T, count int) *cluster {
	c := &cluster{t: t, dir: t.TempDir()}
	for i := range c.addrs {
		// Un port libre, rendu tout de suite pour kv-go. Pas « :0 » : Linux le choisirait au-dessus de 32768, là où il
		// prend aussi les ports de départ de toutes les connexions, et une d'elles l'occuperait pendant que le nœud est tué.
		for c.addrs[i] == "" {
			ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", 10000+rand.IntN(20000)))
			if err == nil {
				c.addrs[i] = ln.Addr().String()
				ln.Close()
			}
		}
	}
	if err := os.WriteFile(filepath.Join(c.dir, "mdp"), []byte(testPassword), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		for j := range 3 {
			if i != j {
				c.links[i][j] = newLink(t, c.addrs[j])
			}
		}
	}
	t.Cleanup(func() {
		for i := range 3 {
			c.kill(i)
			logs, _ := os.ReadFile(c.logPath(i))
			if strings.Contains(string(logs), "DATA RACE") || strings.Contains(string(logs), "panic") {
				t.Errorf("nœud %d : panic ou accès concurrent, voir son journal", i+1)
			}
			if t.Failed() {
				t.Logf("journal du nœud %d :\n%s", i+1, logs)
			}
		}
	})
	for i := range count {
		c.start(i)
	}
	return c
}

func (c *cluster) logPath(i int) string { return filepath.Join(c.dir, fmt.Sprintf("%d.log", i+1)) }

// start lance (ou relance) le nœud i avec son fichier.
func (c *cluster) start(i int) {
	c.t.Helper()
	var nodes []string
	for j := range 3 {
		if i == j {
			nodes = append(nodes, c.addrs[i])
		} else {
			nodes = append(nodes, c.links[i][j].addr)
		}
	}
	_, port, _ := net.SplitHostPort(c.addrs[i])
	// Le programme lancé est ce test lui-même, jamais une entrée extérieure.
	// nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command
	p := exec.Command(os.Args[0], "-port", port, "-password-file", filepath.Join(c.dir, "mdp"),
		"-cluster-nodes", strings.Join(nodes, ","), "-cluster-id", strconv.Itoa(i+1))
	p.Env, p.Dir = append(os.Environ(), "KVGO_NOEUD=1"), c.dir
	logs, err := os.OpenFile(c.logPath(i), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		c.t.Fatal(err)
	}
	defer logs.Close()
	p.Stderr = logs
	if err := p.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.procs[i] = p
}

// kill tue le nœud i sans prévenir, comme une panne. Il n'a le temps de rien écrire.
func (c *cluster) kill(i int) {
	if p := c.procs[i]; p != nil {
		p.Process.Kill()
		p.Wait()
		c.procs[i] = nil
	}
}

// dial ouvre une connexion authentifiée vers le nœud i.
func (c *cluster) dial(i int) (*client, error) {
	conn, err := net.DialTimeout("tcp", c.addrs[i], time.Second)
	if err != nil {
		return nil, err
	}
	cl := &client{conn, bufio.NewReader(conn)}
	if got, err := cl.do("AUTH", testPassword); err != nil || got != "+OK" {
		conn.Close()
		return nil, fmt.Errorf("AUTH : %q, %v", got, err)
	}
	return cl, nil
}

// ask envoie une commande au nœud i sur une connexion neuve.
func (c *cluster) ask(i int, args ...string) (string, error) {
	cl, err := c.dial(i)
	if err != nil {
		return "", err
	}
	defer cl.Close()
	return cl.do(args...)
}

// refused dit si la réponse garantit que rien n'a été fait : on peut réessayer ailleurs sans risque.
func refused(got string) bool {
	return strings.HasPrefix(got, "-MOVED") || strings.HasPrefix(got, "-CLUSTERDOWN") || strings.HasPrefix(got, "-TRYAGAIN")
}

// leader attend qu'un nœud, autre que except, réponde aux lectures, et rend son numéro.
func (c *cluster) leader(except int) int {
	c.t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		for i := range 3 {
			if i == except || c.procs[i] == nil {
				continue
			}
			if got, err := c.ask(i, "DBSIZE"); err == nil && strings.HasPrefix(got, ":") {
				return i
			}
		}
	}
	c.t.Fatal("aucun chef après 20 s")
	return -1
}

// must exécute une commande sur le chef et vérifie la réponse.
func (c *cluster) must(want string, args ...string) {
	c.t.Helper()
	var got string
	var err error
	for range 5 { // le chef peut changer entre leader et ask
		if got, err = c.ask(c.leader(-1), args...); err == nil && !refused(got) {
			break
		}
	}
	if err != nil || got != want {
		c.t.Fatalf("%v : %q, %v ; attendu %q", args, got, err, want)
	}
}

// same attend que les trois nœuds comptent la même mémoire (INFO répond sur chaque nœud, sans passer par le chef),
// et la rend.
func (c *cluster) same() string {
	c.t.Helper()
	var used [3]string
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		for i := range 3 {
			info, _ := c.ask(i, "INFO")
			used[i] = ""
			for l := range strings.Lines(info) {
				if v, ok := strings.CutPrefix(l, "used_memory:"); ok {
					used[i] = strings.TrimSpace(v)
				}
			}
		}
		if used[0] != "" && used[0] == used[1] && used[1] == used[2] {
			return used[0]
		}
	}
	c.t.Fatalf("les nœuds n'ont pas les mêmes données : %v", used)
	return ""
}

// client : une connexion à un nœud.
type client struct {
	net.Conn
	br *bufio.Reader
}

// send envoie une commande sans attendre la réponse.
func (c *client) send(args ...string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	c.SetDeadline(time.Now().Add(6 * time.Second)) // plus que les 3 s de clusterWait
	_, err := io.WriteString(c, b.String())
	return err
}

// receive lit une réponse : la ligne telle quelle, ou le contenu d'une bulk string.
func (c *client) receive() (string, error) {
	line, err := c.br.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimSuffix(line, "\r\n")
	if !strings.HasPrefix(line, "$") || line == "$-1" {
		return line, nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return "", err
	}
	b := make([]byte, n+2)
	_, err = io.ReadFull(c.br, b)
	return string(b[:n]), err
}

func (c *client) do(args ...string) (string, error) {
	if err := c.send(args...); err != nil {
		return "", err
	}
	return c.receive()
}

// link : un passage TCP vers target, qu'on peut couper et rétablir. C'est notre câble réseau.
type link struct {
	addr  string
	mu    sync.Mutex
	down  bool
	conns map[net.Conn]bool
	bytes atomic.Int64 // passés vers target
}

// Write compte les octets qui passent.
func (l *link) Write(p []byte) (int, error) {
	l.bytes.Add(int64(len(p)))
	return len(p), nil
}

func newLink(t *testing.T, target string) *link {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &link{addr: ln.Addr().String(), conns: map[net.Conn]bool{}}
	t.Cleanup(func() { ln.Close(); l.set(true) })
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				in.Close()
				continue
			}
			l.mu.Lock()
			if l.down {
				in.Close()
				out.Close()
			}
			l.conns[in], l.conns[out] = true, true
			l.mu.Unlock()
			go func() {
				io.Copy(in, out)
				in.Close()
				out.Close()
			}()
			go func() {
				io.Copy(io.MultiWriter(out, l), in)
				in.Close()
				out.Close()
			}()
		}
	}()
	return l
}

// set coupe (down) ou rétablit le passage.
func (l *link) set(down bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.down = down
	if down {
		for c := range l.conns {
			c.Close()
		}
		clear(l.conns)
	}
}

// isolate coupe le nœud i des deux autres, dans les deux sens, ou le rebranche.
func (c *cluster) isolate(i int, down bool) {
	for j := range 3 {
		if j != i {
			c.links[i][j].set(down)
			c.links[j][i].set(down)
		}
	}
}

// TestClusterTue : quatre clients écrivent sans arrêt pendant qu'on tue le chef, puis un suiveur, plusieurs fois.
// Aucune écriture confirmée n'est perdue, même quand on finit par tuer les trois nœuds à la fois.
func TestClusterTue(t *testing.T) {
	c := newCluster(t, 3)

	// D'abord l'expiration : une clé que personne ne relit disparaît des trois nœuds.
	c.must("+OK", "SET", "courte", "x", "PX", "100")
	time.Sleep(1500 * time.Millisecond)
	if used := c.same(); used != "0" {
		t.Fatalf("%s octets utilisés, la clé expirée est encore là", used)
	}

	var mu sync.Mutex
	confirmed := map[string]string{} // les SET qui ont reçu OK
	counted, unsure := 0, 0          // les INCR confirmés, et ceux dont on ne sait rien
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			node := w % 3
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				key, value := fmt.Sprintf("clé:%d:%d", w, n), strconv.Itoa(n)
				cl, err := c.dial(node)
				if err != nil {
					node = (node + 1) % 3
					time.Sleep(10 * time.Millisecond)
					continue
				}
				for { // sur la même connexion tant que ça marche
					set, err := cl.do("SET", key, value)
					if err != nil || set != "+OK" {
						break
					}
					mu.Lock()
					confirmed[key] = value
					mu.Unlock()
					incr, err := cl.do("INCR", "compteur")
					mu.Lock()
					if err == nil && strings.HasPrefix(incr, ":") {
						counted++
					} else if !refused(incr) {
						unsure++
					}
					mu.Unlock()
					select {
					case <-stop:
						cl.Close()
						return
					default:
					}
					n++
					key, value = fmt.Sprintf("clé:%d:%d", w, n), strconv.Itoa(n)
				}
				cl.Close()
				node = (node + 1) % 3
				time.Sleep(10 * time.Millisecond)
			}
		})
	}

	// progress attend 20 nouvelles écritures confirmées : un temps fixe ne prouverait rien sur une machine lente.
	progress := func() {
		t.Helper()
		count := func() int { mu.Lock(); defer mu.Unlock(); return len(confirmed) }
		start := count()
		for end := time.Now().Add(20 * time.Second); count() < start+20; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%d écritures en 20 s, 20 attendues : le cluster n'avance plus", count()-start)
			}
		}
	}
	for round := range 6 {
		victim := c.leader(-1)
		if round%3 == 2 {
			victim = (victim + 1) % 3 // un suiveur
		}
		progress()
		c.kill(victim)
		progress() // les deux autres repartent sans lui
		c.start(victim)
	}
	close(stop)
	wg.Wait()
	c.same()

	verify := func(when string) {
		t.Helper()
		cl, err := c.dial(c.leader(-1))
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		for key, want := range confirmed {
			if got, err := cl.do("GET", key); err != nil || got != want {
				t.Fatalf("%s : %s = %q, %v ; OK avait été répondu pour %q", when, key, got, err, want)
			}
		}
		got, _ := cl.do("GET", "compteur")
		if n, _ := strconv.Atoi(got); n < counted || n > counted+unsure {
			t.Fatalf("%s : compteur à %s, entre %d et %d attendu", when, got, counted, counted+unsure)
		}
	}
	verify("après six pannes")

	for i := range 3 {
		c.kill(i)
	}
	for i := range 3 {
		c.start(i)
	}
	c.leader(-1)
	verify("après l'arrêt des trois nœuds")
	c.same()
	t.Logf("%d SET et %d INCR confirmés, %d INCR incertains", len(confirmed), counted, unsure)
}

// TestClusterGele : le chef est gelé, un autre est élu et change une valeur. Réveillé, l'ancien se croit encore
// chef : il ne doit jamais donner l'ancienne valeur, même à une demande déjà arrivée dans sa socket.
func TestClusterGele(t *testing.T) {
	c := newCluster(t, 3)
	for n := range 4 {
		c.must("+OK", "SET", "k", fmt.Sprint("vieille", n))
		old := c.leader(-1)
		cl, err := c.dial(old)
		if err != nil {
			t.Fatal(err)
		}
		c.procs[old].Process.Signal(syscall.SIGSTOP)
		now := fmt.Sprint("neuve", n)
		if got, err := c.ask(c.leader(old), "SET", "k", now); got != "+OK" {
			t.Fatalf("écriture sans l'ancien chef : %q, %v", got, err)
		}
		if err := cl.send("GET", "k"); err != nil {
			t.Fatal(err)
		}
		c.procs[old].Process.Signal(syscall.SIGCONT)
		if got, err := cl.receive(); err != nil || got != now && !refused(got) {
			t.Fatalf("l'ancien chef réveillé répond %q, %v ; attendu %q ou un refus", got, err, now)
		}
		cl.Close()
		c.same()
	}
}

// TestClusterIsole : le réseau du chef est coupé, mais les clients le joignent encore. Il ne confirme plus rien et
// ne donne plus de vieille valeur. Rebranché, il oublie l'écriture jamais confirmée et rattrape les autres.
func TestClusterIsole(t *testing.T) {
	c := newCluster(t, 3)
	c.must("+OK", "SET", "k", "vieille")
	old := c.leader(-1)
	c.isolate(old, true)
	if got, err := c.ask(old, "SET", "k", "jamais"); err != nil || !strings.HasPrefix(got, "-") {
		t.Fatalf("le chef isolé répond %q, %v à une écriture", got, err)
	}
	next := c.leader(old)
	if got, err := c.ask(next, "SET", "k", "neuve"); got != "+OK" {
		t.Fatalf("écriture sur le nouveau chef : %q, %v", got, err)
	}
	if got, err := c.ask(old, "GET", "k"); err != nil || !refused(got) {
		t.Fatalf("le nœud isolé répond %q, %v à une lecture", got, err)
	}
	if got, _ := c.ask(3-old-next, "GET", "k"); !strings.HasPrefix(got, "-MOVED 0 ") {
		t.Fatalf("un suiveur répond %q, il devait renvoyer vers le chef", got)
	}
	c.isolate(old, false)
	c.same()
	c.must("neuve", "GET", "k")
}

// blobSize et blobs : 40 Mio de données. Assez pour que l'envoi d'une photo dure, et plus que ce que le chef garde de son
// journal en mémoire (16 Mio).
const (
	blobSize = 512 << 10
	blobs    = 80
)

// waitFor attend que cond soit vraie, en regardant très souvent : elle sert à couper un nœud au bon moment.
func (c *cluster) waitFor(what string, cond func() bool) {
	c.t.Helper()
	for end := time.Now().Add(30 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			c.t.Fatalf("toujours pas : %s", what)
		}
	}
}

// TestClusterPhoto : le journal raccourci (V2.4). Un nœud neuf, puis des nœuds trop en retard, reçoivent une photo des
// données, et on tue le receveur ou le chef à chaque étape. Tout ce qui a été confirmé doit rester.
func TestClusterPhoto(t *testing.T) {
	c := newCluster(t, 2) // le troisième n'a jamais existé
	blob := func(n int) string { return strings.Repeat(string(rune('a'+n%26)), blobSize) }
	want, n := map[string]string{}, 0
	fill := func(count int) {
		t.Helper()
		cl, err := c.dial(c.leader(-1))
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		for range count {
			key := fmt.Sprint("blob:", n%blobs)
			if got, err := cl.do("SET", key, blob(n)); got != "+OK" {
				t.Fatalf("SET %s : %q, %v", key, got, err)
			}
			want[key] = blob(n)
			n++
		}
	}
	verify := func(when string) {
		t.Helper()
		cl, err := c.dial(c.leader(-1))
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		for key, v := range want {
			if got, err := cl.do("GET", key); err != nil || got != v {
				t.Fatalf("%s : %s a %d octets et commence par %.10q, %v ; attendu %.10q", when, key, len(got), got, err, v)
			}
		}
	}
	size := func(i int, suffix string) int64 {
		fi, err := os.Stat(filepath.Join(c.dir, fmt.Sprintf("raft-%d.aof%s", i+1, suffix)))
		if err != nil {
			return 0
		}
		return fi.Size()
	}
	logged := func(i int, line string) int {
		logs, _ := os.ReadFile(c.logPath(i))
		return strings.Count(string(logs), line)
	}
	received := func(i int) int { return logged(i, "données reçues") } // combien de photos le nœud i a installées

	// sync attend que les trois nœuds aient tout appliqué. Remplacer un blob par un autre ne change pas la mémoire
	// utilisée, que compare same : il faut une clé de plus.
	sync := func() {
		t.Helper()
		key := fmt.Sprint("marque:", len(want))
		c.must("+OK", "SET", key, "x")
		want[key] = "x"
		c.same()
	}

	fill(blobs)
	c.start(2)
	sync()
	if received(2) != 1 {
		t.Fatalf("le nœud neuf a installé %d photos, 1 attendue", received(2))
	}

	for _, step := range []string{"pendant l'envoi, receveur", "pendant l'envoi, chef", "pendant l'écriture, receveur",
		"pendant l'écriture, chef", "juste après, receveur", "juste après, les trois"} {
		chief := c.leader(-1)
		late := (chief + 1) % 3
		c.kill(late)
		fill(blobs/2 + 5)
		sent, disk, photos := c.links[chief][late].bytes.Load(), size(late, ""), received(late)
		c.start(late)
		when, who, _ := strings.Cut(step, ", ")
		c.waitFor(step, func() bool {
			switch when {
			case "pendant l'envoi":
				return c.links[chief][late].bytes.Load() > sent+blobs/4*blobSize
			case "pendant l'écriture":
				return size(late, "") > disk+2*blobSize
			}
			return received(late) > photos
		})
		if when != "juste après" && received(late) != photos {
			t.Logf("%s : trop tard, la photo était déjà installée", step)
		}
		for i := range 3 {
			if who == "les trois" || who == "chef" && i == chief || who == "receveur" && i == late {
				c.kill(i)
			}
		}
		key := "après " + step
		if who != "les trois" {
			c.must("+OK", "SET", key, "x") // le cluster continue
			want[key] = "x"
		}
		for i := range 3 {
			if c.procs[i] == nil {
				c.start(i)
			}
		}
		sync()
		verify(step)
	}

	// La réécriture du fichier, sur chaque nœud, coupée pendant qu'elle s'écrit, puis menée au bout.
	for i := range 3 {
		if got, err := c.ask(i, "BGREWRITEAOF"); !strings.HasPrefix(got, "+Background") {
			t.Fatalf("BGREWRITEAOF : %q, %v", got, err)
		}
		c.waitFor("la réécriture commence", func() bool { return size(i, ".rewrite") > 0 })
		c.kill(i)
		if size(i, ".rewrite") == 0 {
			t.Logf("nœud %d : trop tard, la réécriture était finie", i+1)
		}
		c.start(i)
		sync()
		before := logged(i, "journal réécrit")
		c.ask(i, "BGREWRITEAOF") // une autre tourne peut-être déjà : elle convient aussi
		c.waitFor("la réécriture finit", func() bool { return logged(i, "journal réécrit") > before })
		if got := size(i, ""); got > (blobs+1)*blobSize {
			t.Fatalf("nœud %d : %d octets après la réécriture", i+1, got)
		}
		c.kill(i)
		c.start(i)
		sync()
	}
	verify("après les réécritures")
	c.kill(c.leader(-1)) // un autre nœud, qui a reçu une photo, donne les mêmes données
	verify("avec un autre chef")
}

// TestClusterConfig : une configuration dangereuse est refusée au démarrage.
func TestClusterConfig(t *testing.T) {
	if n, err := clusterConfig("a:1,b:1,c:1", 3); err != nil || len(n) != 3 {
		t.Errorf("trois nœuds : %v, %v", n, err)
	}
	for _, bad := range []struct {
		list string
		id   int
	}{{"", 1}, {"a:1,b:1", 1}, {"a:1,b:1,a:1", 1}, {"a:1,b:1,c", 1}, {"a:1,b:1,:1", 1}, {"a:1,b:1,c:1", 0}, {"a:1,b:1,c:1", 4}, {"a:1,b:1,c:1,d:1", 1}} {
		if _, err := clusterConfig(bad.list, bad.id); err == nil {
			t.Errorf("%q avec le numéro %d accepté", bad.list, bad.id)
		}
	}
}
