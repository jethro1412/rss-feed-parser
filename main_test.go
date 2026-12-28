package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const sampleRSS = `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Example News</title>
    <item>
      <guid>rss-2</guid>
      <title>Second Story &amp; Update</title>
      <link>https://example.com/2</link>
      <description><![CDATA[<p>Hello <b>world</b> &amp; friends.</p>]]></description>
      <pubDate>Mon, 28 Dec 2026 08:00:00 +0000</pubDate>
    </item>
    <item>
      <guid>rss-1</guid>
      <title>First Story</title>
      <link>https://example.com/1</link>
      <description>Older item</description>
      <pubDate>Sun, 27 Dec 2026 08:00:00 +0000</pubDate>
    </item>
  </channel>
</rss>`

const sampleAtom = `<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Go Releases</title>
  <entry>
    <id>atom-1</id>
    <title>Go 1.26 Released</title>
    <link rel="self" href="https://example.org/self"/>
    <link rel="alternate" href="https://example.org/go126"/>
    <summary>Fast &amp; small binaries.</summary>
    <updated>2026-12-28T07:00:00Z</updated>
  </entry>
</feed>`

func TestParseRSSAndAtom(t *testing.T) {
	rssItems, err := parseFeed(strings.NewReader(sampleRSS), "https://example.com/rss")
	if err != nil {
		t.Fatalf("parse RSS: %v", err)
	}
	if len(rssItems) != 2 {
		t.Fatalf("expected 2 RSS items, got %d", len(rssItems))
	}
	if rssItems[0].Title != "Second Story & Update" {
		t.Fatalf("unexpected RSS title: %q", rssItems[0].Title)
	}
	if rssItems[0].Description != "Hello world & friends." {
		t.Fatalf("unexpected RSS description: %q", rssItems[0].Description)
	}

	atomItems, err := parseFeed(strings.NewReader(sampleAtom), "https://example.org/atom")
	if err != nil {
		t.Fatalf("parse Atom: %v", err)
	}
	if len(atomItems) != 1 {
		t.Fatalf("expected 1 Atom item, got %d", len(atomItems))
	}
	if atomItems[0].Link != "https://example.org/go126" {
		t.Fatalf("expected alternate link, got %q", atomItems[0].Link)
	}
	if atomItems[0].FeedTitle != "Go Releases" {
		t.Fatalf("unexpected Atom feed title: %q", atomItems[0].FeedTitle)
	}
}

func TestLoadDotEnv(t *testing.T) {
	dir := t.TempDir()
	envFile := filepath.Join(dir, ".env")
	content := "# comment\nTEST_RSS_A=\"hello\"\nexport TEST_RSS_B='world'\nTEST_RSS_EXISTING=from_file\n"
	if err := os.WriteFile(envFile, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("TEST_RSS_EXISTING", "from_env")
	t.Cleanup(func() {
		_ = os.Unsetenv("TEST_RSS_A")
		_ = os.Unsetenv("TEST_RSS_B")
	})

	if err := loadDotEnv(envFile); err != nil {
		t.Fatalf("loadDotEnv: %v", err)
	}
	if got := os.Getenv("TEST_RSS_A"); got != "hello" {
		t.Fatalf("TEST_RSS_A = %q, want hello", got)
	}
	if got := os.Getenv("TEST_RSS_B"); got != "world" {
		t.Fatalf("TEST_RSS_B = %q, want world", got)
	}
	if got := os.Getenv("TEST_RSS_EXISTING"); got != "from_env" {
		t.Fatalf("existing env var overwritten: got %q", got)
	}
}

func TestEndToEndPollDedupeAndRetry(t *testing.T) {
	var feedVersion atomic.Int32
	var received []map[string]any
	var webhookCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rss":
			if feedVersion.Load() == 0 {
				_, _ = w.Write([]byte(sampleRSS))
			} else {
				updated := strings.Replace(sampleRSS, "<item>", `<item>
      <guid>rss-3</guid>
      <title>Third Story</title>
      <link>https://example.com/3</link>
      <description>Brand new</description>
      <pubDate>Mon, 28 Dec 2026 09:00:00 +0000</pubDate>
    </item><item>`, 1)
				_, _ = w.Write([]byte(updated))
			}
		case "/atom":
			_, _ = w.Write([]byte(sampleAtom))
		case "/webhook":
			if webhookCalls.Add(1) == 1 {
				w.Header().Set("Retry-After", "0.05")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			var payload map[string]any
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Errorf("decode webhook payload: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			received = append(received, payload)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	statePath := filepath.Join(t.TempDir(), "seen.json")
	cfg := Config{
		FeedURLs:         []string{srv.URL + "/rss", srv.URL + "/atom"},
		WebhookURL:       srv.URL + "/webhook",
		WebhookFormat:    "discord",
		WebhookUsername:  "RSS Bot",
		HTTPTimeout:      5 * time.Second,
		StateFile:        statePath,
		InitialPostLimit: 1,
		UserAgent:        "rss-feed-parser-test",
	}

	st, err := loadState(statePath)
	if err != nil {
		t.Fatal(err)
	}

	// Cycle 1: initial seed posts 1 item per feed (2 total), marks rss-1 seen without posting.
	runCycle(context.Background(), srv.Client(), cfg, st, false)
	if len(received) != 2 {
		t.Fatalf("cycle 1: expected 2 webhook deliveries, got %d", len(received))
	}

	// Reload state from disk and add a new item to RSS feed.
	stReloaded, err := loadState(statePath)
	if err != nil {
		t.Fatal(err)
	}
	feedVersion.Store(1)

	// Cycle 2: only the newly added item ("Third Story") should be posted.
	runCycle(context.Background(), srv.Client(), cfg, stReloaded, false)
	if len(received) != 3 {
		t.Fatalf("cycle 2: expected 3 total deliveries, got %d", len(received))
	}

	embeds := received[2]["embeds"].([]any)
	embed := embeds[0].(map[string]any)
	if embed["title"] != "Third Story" {
		t.Fatalf("expected Third Story, got %v", embed["title"])
	}
}

func TestWebhookPayloadFormats(t *testing.T) {
	item := Item{
		ID:        "id-1",
		FeedTitle: "Feed",
		FeedURL:   "https://example.com/rss",
		Title:     "Hello",
		Link:      "https://example.com/hello",
	}

	for _, format := range []string{"discord", "plain", "json"} {
		body, err := buildWebhookPayload(Config{
			WebhookFormat:   format,
			WebhookUsername: "RSS Bot",
		}, item)
		if err != nil {
			t.Fatalf("format %s: %v", format, err)
		}
		var m map[string]any
		if err := json.Unmarshal(body, &m); err != nil {
			t.Fatalf("format %s invalid json: %v", format, err)
		}
	}
}
