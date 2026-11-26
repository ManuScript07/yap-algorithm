package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"yap-algorithm/internal/domain"
)

// Uses a local gateway and short-lived fixture credentials. The app and CPU
// workers keep serving during a GPU-only stop and a worker-only socket outage.
func TestSupabaseLocalVisionSoak(t *testing.T) {
	setting := os.Getenv("YAP_VISION_SOAK_MINUTES")
	if setting == "" || setting == "0" {
		t.Skip("enable -VisionSoakMinutes in test-feed-worker-storage-local.ps1")
	}
	minutes, err := strconv.Atoi(setting)
	if err != nil || minutes < 5 || minutes > 30 || localSupabaseTarget(t).port != 55322 ||
		os.Getenv("YAP_SUPABASE_MODEL_TEST") != "1" {
		t.Fatal("vision soak requires 5 to 30 minutes, isolated Supabase, and real E5")
	}
	mediaKey, visionKey, rankerKey := os.Getenv("YAP_TEST_MEDIA_GATEWAY_KEY"),
		os.Getenv("YAP_TEST_VISION_GATEWAY_KEY"), os.Getenv("YAP_TEST_RECOMMENDATION_GATEWAY_KEY")
	if mediaKey == "" || visionKey == "" || rankerKey == "" {
		t.Fatal("three isolated gateway keys are required")
	}
	p := stage5Pool(t)
	ctx := context.Background()
	var isolated bool
	if err := p.QueryRow(ctx, `select s.rollout_mode='off'
        and not exists(select 1 from recsys.vision_jobs)
        and not exists(select 1 from media.workers where expires_at>statement_timestamp())
        from recsys.vision_settings s`).Scan(&isolated); err != nil || !isolated {
		t.Fatal("vision soak requires off mode and an isolated worker queue", err)
	}

	client := soakHTTP{localSupabaseTarget(t).apiURL, os.Getenv("YAP_SUPABASE_LOCAL_ANON_KEY"),
		&http.Client{Timeout: 8 * time.Second}}
	var authors, authorTokens, readerTokens []string
	users := make([]string, 0, 36)
	t.Cleanup(func() { cleanupVisionSoak(t, p, client, users) })
	for i := range 36 {
		id := domain.UUID()
		sbExec(t, p, "insert into auth.users(id,is_sso_user,is_anonymous) values($1,false,false)", id)
		users = append(users, id)
		token := localMediaJWT(t, id)
		if i < 24 {
			authors, authorTokens = append(authors, id), append(authorTokens, token)
		} else {
			readerTokens = append(readerTokens, token)
		}
	}
	sbExec(t, p, "select recsys.set_vision_rollout('all')")
	t.Cleanup(func() { sbExec(t, p, "select recsys.set_vision_rollout('off')") })

	output, err := filepath.Abs(filepath.Join("..", ".local", "vision-soak-"+domain.UUID()))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(output, 0700); err != nil {
		t.Fatal(err)
	}
	build := func(name string) string {
		t.Helper()
		binary := filepath.Join(output, name+".exe")
		cmd := exec.Command("go", "build", "-o", binary, "./cmd/"+name)
		cmd.Dir = ".."
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v %s", name, err, out)
		}
		return binary
	}
	start := func(name string, cmd *exec.Cmd, env ...string) *soakProcess {
		t.Helper()
		log, err := os.Create(filepath.Join(output, name+".log"))
		if err != nil {
			t.Fatal(err)
		}
		// Pass platform settings and explicit local credentials only.
		for _, name := range []string{"PATH", "SystemRoot", "WINDIR", "APPDATA", "LOCALAPPDATA", "USERPROFILE", "TEMP", "TMP", "ProgramFiles"} {
			if value, ok := os.LookupEnv(name); ok {
				cmd.Env = append(cmd.Env, name+"="+value)
			}
		}
		cmd.Env = append(cmd.Env, env...)
		cmd.Dir, cmd.Stdout, cmd.Stderr = "..", log, log
		if err := cmd.Start(); err != nil {
			log.Close()
			t.Fatalf("start %s: %v", name, err)
		}
		proc := &soakProcess{cmd: cmd, log: log}
		t.Cleanup(proc.stop)
		return proc
	}

	mediaBinary, rankerBinary := build("media-worker"), build("worker")
	start("media", exec.Command(mediaBinary, "-concurrency", "1"),
		"SUPABASE_URL="+testStorageGatewayOrigin, "SUPABASE_PUBLISHABLE_KEY="+client.key,
		"MEDIA_STORAGE_GATEWAY_KEY="+mediaKey)
	start("recommendations", exec.Command(rankerBinary, "-concurrency", "2"),
		"SUPABASE_URL="+testStorageGatewayOrigin, "SUPABASE_PUBLISHABLE_KEY="+client.key,
		"RECOMMENDATION_GATEWAY_KEY="+rankerKey, "MODEL_URL=http://127.0.0.1:8091", "YAP_VISION_PILOT=1")

	gateway, _ := url.Parse(testStorageGatewayOrigin)
	route := httputil.NewSingleHostReverseProxy(gateway)
	var disconnected atomic.Bool
	var failedRequests atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !disconnected.Load() {
			route.ServeHTTP(w, r)
			return
		}
		failedRequests.Add(1)
		if socket, ok := w.(http.Hijacker); ok {
			if conn, _, err := socket.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(proxy.Close)

	type feedProbe struct {
		milliseconds []float64
		failures     int
		visual       int
	}
	result := make(chan feedProbe, 1)
	feedCtx, stopFeed := context.WithCancel(ctx)
	go func() {
		var measured feedProbe
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		sessions := make([]scrollPage, len(readerTokens))
		i := 0
		for {
			select {
			case <-feedCtx.Done():
				result <- measured
				return
			case <-ticker.C:
				viewer := i % len(sessions)
				session := sessions[viewer]
				if session.Next == "" || i/len(sessions)%3 == 0 {
					session = scrollPage{Session: domain.UUID()}
				}
				before := time.Now()
				raw, status, err := client.rpc(readerTokens[viewer], "get_for_you_feed_v2", scrollArgs(session.Session, session.Next, 20))
				measured.milliseconds = append(measured.milliseconds, float64(time.Since(before))/float64(time.Millisecond))
				var page scrollPage
				if err != nil || status != 200 || json.Unmarshal(raw, &page) != nil ||
					page.Session != session.Session || page.More != (page.Next != "") {
					measured.failures++
				} else {
					sessions[viewer] = page
					if bytes.Contains(raw, []byte(`"similar_photos"`)) {
						measured.visual++
					}
				}
				i++
			}
		}
	}()
	stopProbes := func() feedProbe {
		stopFeed()
		metrics := <-result
		return metrics
	}
	stoppedProbes := false
	defer func() {
		if !stoppedProbes {
			stopProbes()
		}
	}()

	duration := time.Duration(minutes) * time.Minute
	began := time.Now()
	deadline := began.Add(duration)
	nextUpload, nextSample := began, began
	const offline = 90 * time.Second
	const outage = 20 * time.Second
	var vision *soakProcess
	var faulted, restored bool
	var restoreAt time.Time
	var posts, photos, offlinePosts, pending, indexed, peak int
	var oldest, peakOldest float64
	var publicationMs []float64
	var caughtUp bool
	for {
		now := time.Now()
		elapsed := now.Sub(began)
		if vision == nil && elapsed >= offline {
			if offlinePosts < 5 || indexed != 0 || pending < 5 {
				t.Fatalf("GPU-off phase did not build an independent queue: posts=%d pending=%d indexed=%d", offlinePosts, pending, indexed)
			}
			cache, err := filepath.Abs("../.cache/huggingface")
			if err != nil {
				t.Fatal(err)
			}
			vision = start("vision", exec.Command(os.Getenv("YAP_VISION_PYTHON"), "-B", "ml/vision_worker.py", "--device", "cuda"),
				"SUPABASE_URL="+proxy.URL, "SUPABASE_ANON_KEY="+client.key,
				"VISION_STORAGE_GATEWAY_KEY="+visionKey, "HF_HOME="+cache)
			t.Logf("started CUDA with %d queued photos after %d publications", pending, offlinePosts)
		}
		if !faulted && elapsed >= duration/2 {
			if indexed == 0 {
				t.Fatal("vision worker did not complete a photo before the outage")
			}
			disconnected.Store(true)
			faulted = true
			t.Log("dropped only the vision worker's gateway sockets")
		}
		if faulted && !restored && elapsed >= duration/2+outage {
			if err := p.QueryRow(ctx, "select clock_timestamp()").Scan(&restoreAt); err != nil {
				t.Fatal(err)
			}
			disconnected.Store(false)
			restored = true
			t.Log("restored the vision worker connection without restarting the process")
		}
		if !now.Before(nextUpload) && now.Before(deadline) {
			count := 1
			if posts%4 == 0 {
				count = 3
			}
			started := time.Now()
			post := uploadVisionSoakPost(t, p, client, authorTokens[posts%len(authors)], photos, count)
			publicationMs = append(publicationMs, float64(time.Since(started))/float64(time.Millisecond))
			posts++
			photos += count
			if vision == nil {
				offlinePosts++
			}
			if posts == 1 {
				for _, reader := range users[len(authors):] {
					delivery := sbDelivery(t, sbFixture{admin: p}, reader, post)
					sbAction(t, sbFixture{admin: p}, reader, domain.UUID(), delivery, "like")
				}
			}
			nextUpload = now.Add(12 * time.Second)
		}
		if !now.Before(nextSample) {
			sampleCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			err := p.QueryRow(sampleCtx, `select
                count(*) filter(where e.photo_id is null),
                count(e.photo_id),
                coalesce(max(extract(epoch from clock_timestamp()-p.created_at)) filter(where e.photo_id is null),0)::float8
                from feed.posts p join feed.photo_uploads a on a.draft_id=p.id and a.state='attached'
                left join recsys.vision_embeddings e on e.photo_id=a.id
                where p.author_id=any($1::uuid[])`, authors).Scan(&pending, &indexed, &oldest)
			cancel()
			if err != nil {
				t.Fatal(err)
			}
			peak, peakOldest = max(peak, pending), max(peakOldest, oldest)
			caughtUp = caughtUp || restored && pending == 0 && now.Before(deadline)
			if int(elapsed.Seconds())%30 < 3 || !now.Before(deadline) && pending == 0 {
				t.Logf("wall=%s posts=%d photos=%d indexed=%d pending=%d oldest=%.1fs", elapsed.Round(time.Second), posts, photos, indexed, pending, oldest)
			}
			nextSample = now.Add(2 * time.Second)
			if !now.Before(deadline) && pending == 0 {
				break
			}
		}
		if now.After(deadline.Add(90 * time.Second)) {
			t.Fatalf("vision queue did not drain: %d/%d indexed, %d pending", indexed, photos, pending)
		}
		time.Sleep(100 * time.Millisecond)
	}

	metrics := stopProbes()
	stoppedProbes = true
	if !faulted || !restored || failedRequests.Load() == 0 || indexed != photos ||
		metrics.failures > 0 || len(metrics.milliseconds) < minutes*100 || metrics.visual == 0 {
		t.Fatalf("soak incomplete: uploads=%d indexed=%d failures=%d feed=%d visual_pages=%d", photos, indexed, metrics.failures, len(metrics.milliseconds), metrics.visual)
	}
	var recoverySeconds float64
	var uniquePhotos int
	if err := p.QueryRow(ctx, `select extract(epoch from min(e.indexed_at) filter(where e.indexed_at >= $2)-$2)::float8,
        count(distinct e.source_sha)
        from recsys.vision_embeddings e join feed.posts p on p.id=e.post_id
        where p.author_id=any($1::uuid[])`, authors, restoreAt).Scan(&recoverySeconds, &uniquePhotos); err != nil || uniquePhotos != photos {
		t.Fatalf("expected distinct encoded photos and recovery after the socket outage: %d %v", uniquePhotos, err)
	}
	log, err := os.ReadFile(filepath.Join(output, "vision.log"))
	if err != nil || !strings.Contains(string(log), `"device": "cuda"`) || !strings.Contains(string(log), `"encoded":`) {
		t.Fatal("CUDA startup and real inference were not observed")
	}
	feed, publications := summarizeFeedTiming(metrics.milliseconds), summarizeFeedTiming(publicationMs)
	t.Logf("feed n=%d p95=%.2fms p99=%.2fms visual_pages=%d; publication n=%d p95=%.2fms p99=%.2fms",
		feed.Count, feed.P95, feed.P99, metrics.visual, publications.Count, publications.P95, publications.P99)
	t.Logf("vision peak pending=%d oldest=%.2fs; socket failures=%d recovery=%.2fs; caught up while uploading=%t",
		peak, peakOldest, failedRequests.Load(), recoverySeconds, caughtUp)
	if feed.P95 > 300 || feed.P99 > 800 {
		t.Error("foreground feed exceeded the existing HTTP latency budget")
	}
}

func uploadVisionSoakPost(t *testing.T, p *pgxpool.Pool, client soakHTTP, token string, seed, count int) string {
	t.Helper()
	post := domain.UUID()
	ids := make([]string, 0, count)
	for i := range count {
		photo := domain.UUID()
		pngFile := (seed+i)%5 == 0
		mime := "image/jpeg"
		if pngFile {
			mime = "image/png"
		}
		data := patternedMediaImage(t, 640+((seed+i)%3)*160, 480+((seed+i)%3)*120, pngFile, seed+i)
		raw, status, err := client.rpc(token, "reserve_feed_photo", map[string]any{
			"requested_post": post, "requested_photo": photo, "requested_bytes": len(data), "requested_mime": mime,
		})
		var intent struct{ Path string }
		if err != nil || status != 200 || json.Unmarshal(raw, &intent) != nil || intent.Path == "" {
			t.Fatalf("photo reservation failed: %d", status)
		}
		if _, status, err := client.call("POST", "/storage/v1/object/feed-uploads/"+intent.Path, token, mime, data); err != nil || status != 200 {
			t.Fatalf("photo upload failed: %d", status)
		}
		if _, status, err := client.rpc(token, "confirm_feed_photo", map[string]string{"requested_photo": photo}); err != nil || status != 200 {
			t.Fatalf("photo confirmation failed: %d", status)
		}
		ids = append(ids, photo)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	for {
		var ready int
		if err := p.QueryRow(ctx, "select count(*) from feed.photo_uploads where id=any($1::uuid[]) and state='ready'", ids).Scan(&ready); err != nil {
			t.Fatal("photo preparation did not finish", err)
		}
		if ready == len(ids) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if _, status, err := client.rpc(token, "publish_feed_post", map[string]any{
		"requested_id": post, "requested_photos": ids, "requested_text": "Утренние фотографии из поездки",
	}); err != nil || status != 200 {
		t.Fatalf("vision soak publication failed: %d", status)
	}
	return post
}

func cleanupVisionSoak(t *testing.T, p *pgxpool.Pool, client soakHTTP, users []string) {
	t.Helper()
	sbExec(t, p, `delete from media.workers where id in (
        select a.worker_id from feed.photo_uploads a join feed.post_drafts d on d.id=a.draft_id
        where d.owner_id=any($1::uuid[])
    )`, users)
	sbExec(t, p, "delete from public.profiles where id=any($1::uuid[])", users)
	for _, bucket := range []string{"feed-uploads", "feed-media"} {
		rows, err := p.Query(context.Background(), "select name from storage.objects where bucket_id=$1 and split_part(name,'/',1)=any($2::text[])", bucket, users)
		if err != nil {
			t.Error(err)
			continue
		}
		var paths []string
		for rows.Next() {
			var path string
			if err := rows.Scan(&path); err != nil {
				t.Error(err)
				break
			}
			paths = append(paths, path)
		}
		if rows.Err() != nil {
			t.Error(rows.Err())
		}
		rows.Close()
		for len(paths) > 0 {
			count := min(80, len(paths))
			data, _ := json.Marshal(map[string]any{"prefixes": paths[:count]})
			if _, status, err := client.call("DELETE", "/storage/v1/object/"+bucket, os.Getenv("YAP_SUPABASE_LOCAL_SERVICE_KEY"), "application/json", data); err != nil || status != 200 {
				t.Errorf("fixture file cleanup failed: %d", status)
				break
			}
			paths = paths[count:]
		}
	}
	sbExec(t, p, "delete from media.cleanup_jobs where split_part(path,'/',1)=any($1::text[])", users)
	sbExec(t, p, "delete from auth.users where id=any($1::uuid[])", users)
}
