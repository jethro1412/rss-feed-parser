package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"html"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	maxFeedBytes  = 5 << 20 // 5 MiB cap per feed response
	maxSeenItems  = 5000    // ponytail: fixed cap in JSON state file, swap to SQLite if tracking 50k+ items
	embedColor    = 0x5865F2
	postDelay     = 500 * time.Millisecond
	maxWebhookTry = 3
)

type Config struct {
	FeedURLs         []string
	WebhookURL       string
	WebhookFormat    string // discord | plain | json
	WebhookUsername  string
	PollInterval     time.Duration
	HTTPTimeout      time.Duration
	StateFile        string
	InitialPostLimit int
	UserAgent        string
}

type Item struct {
	ID          string
	FeedTitle   string
	FeedURL     string
	Title       string
	Link        string
	Description string
	Published   time.Time
}

type State struct {
	Feeds map[string]bool  `json:"feeds"`
	Seen  map[string]int64 `json:"seen"`
}

func main() {
	envPath := flag.String("env", ".env", "path to .env config file")
	once := flag.Bool("once", false, "fetch feeds once and exit")
	dryRun := flag.Bool("dry-run", false, "print matching items instead of posting to webhook")
	flag.Parse()

	if err := loadDotEnv(*envPath); err != nil {
		log.Fatalf("load env file: %v", err)
	}

	cfg, err := loadConfig()
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	st, err := loadState(cfg.StateFile)
	if err != nil {
		log.Fatalf("load state: %v", err)
	}

	client := &http.Client{Timeout: cfg.HTTPTimeout}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("started: feeds=%d format=%s interval=%s state=%s dry_run=%v",
		len(cfg.FeedURLs), cfg.WebhookFormat, cfg.PollInterval, cfg.StateFile, *dryRun)

	runCycle(ctx, client, cfg, st, *dryRun)
	if *once {
		return
	}

	ticker := time.NewTicker(cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("shutting down")
			return
		case <-ticker.C:
			runCycle(ctx, client, cfg, st, *dryRun)
		}
	}
}

// ponytail: sequential feed fetch, add a bounded worker pool if polling 50+ feeds
func runCycle(ctx context.Context, client *http.Client, cfg Config, st *State, dryRun bool) {
	for _, feedURL := range cfg.FeedURLs {
		if ctx.Err() != nil {
			return
		}
		if err := processFeed(ctx, client, cfg, st, feedURL, dryRun); err != nil {
			log.Printf("feed %s: %v", feedURL, err)
		}
	}
}

func processFeed(ctx context.Context, client *http.Client, cfg Config, st *State, feedURL string, dryRun bool) error {
	items, err := fetchFeed(ctx, client, cfg.UserAgent, feedURL)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}

	firstRun := !st.Feeds[feedURL]
	var toPost []Item
	now := time.Now().Unix()

	if firstRun {
		limit := min(cfg.InitialPostLimit, len(items))
		toPost = slices.Clone(items[:limit])
	} else {
		for _, item := range items {
			if _, ok := st.Seen[seenKey(feedURL, item.ID)]; !ok {
				toPost = append(toPost, item)
			}
		}
	}

	// Post oldest first so chat messages appear in chronological order.
	slices.Reverse(toPost)

	for i, item := range toPost {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if dryRun {
			log.Printf("[dry-run] %s | %s | %s", item.FeedTitle, item.Title, item.Link)
			continue
		}
		if err := sendWebhook(ctx, client, cfg, item); err != nil {
			return fmt.Errorf("post %q: %w", item.Title, err)
		}
		log.Printf("posted: [%s] %s", item.FeedTitle, item.Title)
		st.Seen[seenKey(feedURL, item.ID)] = now
		if err := saveState(cfg.StateFile, st); err != nil {
			log.Printf("warn: save state: %v", err)
		}
		if i < len(toPost)-1 {
			if err := sleepCtx(ctx, postDelay); err != nil {
				return err
			}
		}
	}

	if dryRun {
		return nil
	}

	if firstRun {
		for _, item := range items {
			st.Seen[seenKey(feedURL, item.ID)] = now
		}
		st.Feeds[feedURL] = true
		if err := saveState(cfg.StateFile, st); err != nil {
			return fmt.Errorf("save state: %w", err)
		}
		log.Printf("seeded feed %s: total=%d posted=%d", feedURL, len(items), len(toPost))
	}

	return nil
}

// --- Config & .env ---

func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if len(v) >= 2 && ((v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'')) {
			v = v[1 : len(v)-1]
		}
		if k != "" {
			if _, exists := os.LookupEnv(k); !exists {
				_ = os.Setenv(k, v)
			}
		}
	}
	return sc.Err()
}

func loadConfig() (Config, error) {
	cfg := Config{
		WebhookURL:       strings.TrimSpace(os.Getenv("WEBHOOK_URL")),
		WebhookFormat:    strings.ToLower(envDefault("WEBHOOK_FORMAT", "discord")),
		WebhookUsername:  envDefault("WEBHOOK_USERNAME", "RSS Bot"),
		StateFile:        envDefault("STATE_FILE", "/data/seen.json"),
		UserAgent:        envDefault("USER_AGENT", "rss-feed-parser/1.0"),
		PollInterval:     15 * time.Minute,
		HTTPTimeout:      15 * time.Second,
		InitialPostLimit: 1,
	}

	rawFeeds := os.Getenv("FEED_URLS")
	for _, part := range strings.FieldsFunc(rawFeeds, func(r rune) bool {
		return r == ',' || r == '\n' || r == ';'
	}) {
		u := strings.TrimSpace(part)
		if u == "" {
			continue
		}
		if err := validateHTTPURL(u); err != nil {
			return cfg, fmt.Errorf("invalid FEED_URLS entry %q: %w", u, err)
		}
		cfg.FeedURLs = append(cfg.FeedURLs, u)
	}
	if len(cfg.FeedURLs) == 0 {
		return cfg, errors.New("FEED_URLS is required (comma-separated list of feed URLs)")
	}

	if err := validateHTTPURL(cfg.WebhookURL); err != nil {
		return cfg, fmt.Errorf("invalid WEBHOOK_URL: %w", err)
	}

	switch cfg.WebhookFormat {
	case "discord", "plain", "json":
	default:
		return cfg, fmt.Errorf("WEBHOOK_FORMAT must be discord, plain, or json (got %q)", cfg.WebhookFormat)
	}

	if v := strings.TrimSpace(os.Getenv("POLL_INTERVAL")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return cfg, fmt.Errorf("invalid POLL_INTERVAL %q", v)
		}
		cfg.PollInterval = d
	}

	if v := strings.TrimSpace(os.Getenv("HTTP_TIMEOUT")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return cfg, fmt.Errorf("invalid HTTP_TIMEOUT %q", v)
		}
		cfg.HTTPTimeout = d
	}

	if v := strings.TrimSpace(os.Getenv("INITIAL_POST_LIMIT")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return cfg, fmt.Errorf("invalid INITIAL_POST_LIMIT %q", v)
		}
		cfg.InitialPostLimit = n
	}

	return cfg, nil
}

func envDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func validateHTTPURL(raw string) error {
	if raw == "" {
		return errors.New("value is empty")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("must be an http or https URL with host")
	}
	return nil
}

// --- Feed Fetch & Parse (RSS 2.0, Atom 1.0, RSS 1.0/RDF) ---

type rssDoc struct {
	Channel struct {
		Title string    `xml:"title"`
		Items []rssItem `xml:"item"`
	} `xml:"channel"`
}

type rssItem struct {
	GUID        string `xml:"guid"`
	Title       string `xml:"title"`
	Link        string `xml:"link"`
	Description string `xml:"description"`
	PubDate     string `xml:"pubDate"`
	DCDate      string `xml:"date"`
}

type atomDoc struct {
	Title   string      `xml:"title"`
	Entries []atomEntry `xml:"entry"`
}

type atomEntry struct {
	ID        string     `xml:"id"`
	Title     string     `xml:"title"`
	Links     []atomLink `xml:"link"`
	Summary   string     `xml:"summary"`
	Content   string     `xml:"content"`
	Published string     `xml:"published"`
	Updated   string     `xml:"updated"`
}

type atomLink struct {
	Href string `xml:"href,attr"`
	Rel  string `xml:"rel,attr"`
}

type rdfDoc struct {
	Channel struct {
		Title string `xml:"title"`
	} `xml:"channel"`
	Items []rssItem `xml:"item"`
}

func fetchFeed(ctx context.Context, client *http.Client, userAgent, feedURL string) ([]Item, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, feedURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Accept", "application/rss+xml, application/atom+xml, application/xml, text/xml;q=0.9, */*;q=0.8")

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	return parseFeed(io.LimitReader(resp.Body, maxFeedBytes), feedURL)
}

// ponytail: UTF-8 XML only via stdlib encoding/xml, add golang.org/x/net/html/charset if non-UTF-8 feeds appear
func parseFeed(r io.Reader, feedURL string) ([]Item, error) {
	dec := xml.NewDecoder(r)
	dec.Entity = xml.HTMLEntity

	var root xml.StartElement
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("read xml: %w", err)
		}
		if se, ok := tok.(xml.StartElement); ok {
			root = se
			break
		}
	}

	switch strings.ToLower(root.Name.Local) {
	case "rss":
		var doc rssDoc
		if err := dec.DecodeElement(&doc, &root); err != nil {
			return nil, fmt.Errorf("decode rss: %w", err)
		}
		return convertRSSItems(doc.Channel.Title, feedURL, doc.Channel.Items), nil

	case "feed":
		var doc atomDoc
		if err := dec.DecodeElement(&doc, &root); err != nil {
			return nil, fmt.Errorf("decode atom: %w", err)
		}
		feedTitle := cleanText(doc.Title, 120)
		if feedTitle == "" {
			feedTitle = feedURL
		}
		items := make([]Item, 0, len(doc.Entries))
		for _, e := range doc.Entries {
			link := pickAtomLink(e.Links)
			desc := e.Summary
			if strings.TrimSpace(desc) == "" {
				desc = e.Content
			}
			pub := firstNonEmpty(e.Published, e.Updated)
			title := cleanText(e.Title, 250)
			items = append(items, Item{
				ID:          itemID(e.ID, link, title, pub),
				FeedTitle:   feedTitle,
				FeedURL:     feedURL,
				Title:       firstNonEmpty(title, link, "(untitled)"),
				Link:        link,
				Description: cleanText(desc, 300),
				Published:   parseDate(pub),
			})
		}
		return items, nil

	case "rdf":
		var doc rdfDoc
		if err := dec.DecodeElement(&doc, &root); err != nil {
			return nil, fmt.Errorf("decode rdf: %w", err)
		}
		return convertRSSItems(doc.Channel.Title, feedURL, doc.Items), nil

	default:
		return nil, fmt.Errorf("unsupported feed format <%s>", root.Name.Local)
	}
}

func convertRSSItems(channelTitle, feedURL string, raw []rssItem) []Item {
	feedTitle := cleanText(channelTitle, 120)
	if feedTitle == "" {
		feedTitle = feedURL
	}
	items := make([]Item, 0, len(raw))
	for _, it := range raw {
		link := strings.TrimSpace(it.Link)
		title := cleanText(it.Title, 250)
		pub := firstNonEmpty(it.PubDate, it.DCDate)
		items = append(items, Item{
			ID:          itemID(it.GUID, link, title, pub),
			FeedTitle:   feedTitle,
			FeedURL:     feedURL,
			Title:       firstNonEmpty(title, link, "(untitled)"),
			Link:        link,
			Description: cleanText(it.Description, 300),
			Published:   parseDate(pub),
		})
	}
	return items
}

func pickAtomLink(links []atomLink) string {
	for _, l := range links {
		if l.Href != "" && (l.Rel == "" || l.Rel == "alternate") {
			return strings.TrimSpace(l.Href)
		}
	}
	for _, l := range links {
		if l.Href != "" {
			return strings.TrimSpace(l.Href)
		}
	}
	return ""
}

func itemID(guid, link, title, pub string) string {
	if s := strings.TrimSpace(guid); s != "" {
		return s
	}
	if s := strings.TrimSpace(link); s != "" {
		return s
	}
	sum := sha256.Sum256([]byte(title + "|" + pub))
	return hex.EncodeToString(sum[:16])
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func parseDate(raw string) time.Time {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}
	}
	layouts := []string{
		time.RFC3339,
		time.RFC3339Nano,
		time.RFC1123Z,
		time.RFC1123,
		time.RFC822Z,
		time.RFC822,
		"Mon, 2 Jan 2006 15:04:05 -0700",
		"Mon, 2 Jan 2006 15:04:05 MST",
		"2006-01-02 15:04:05",
		"2006-01-02",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

func cleanText(raw string, maxRunes int) string {
	var b strings.Builder
	inTag := false
	for _, r := range raw {
		switch {
		case r == '<':
			inTag = true
			b.WriteByte(' ')
		case r == '>':
			inTag = false
		case !inTag:
			b.WriteRune(r)
		}
	}
	s := html.UnescapeString(b.String())
	s = strings.Join(strings.Fields(s), " ")
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	return strings.TrimSpace(string(runes[:maxRunes-3])) + "..."
}

// --- Webhook Delivery ---

func buildWebhookPayload(cfg Config, item Item) ([]byte, error) {
	switch cfg.WebhookFormat {
	case "discord":
		embed := map[string]any{
			"title": item.Title,
			"color": embedColor,
			"footer": map[string]string{
				"text": item.FeedTitle,
			},
		}
		if item.Link != "" {
			embed["url"] = item.Link
		}
		if item.Description != "" {
			embed["description"] = item.Description
		}
		if !item.Published.IsZero() {
			embed["timestamp"] = item.Published.Format(time.RFC3339)
		}
		payload := map[string]any{
			"username": cfg.WebhookUsername,
			"embeds":   []any{embed},
		}
		return json.Marshal(payload)

	case "plain":
		msg := fmt.Sprintf("[%s] %s", item.FeedTitle, item.Title)
		if item.Link != "" {
			msg += "\n" + item.Link
		}
		return json.Marshal(map[string]string{
			"content": msg,
			"text":    msg,
		})

	case "json":
		pub := ""
		if !item.Published.IsZero() {
			pub = item.Published.Format(time.RFC3339)
		}
		return json.Marshal(map[string]string{
			"id":          item.ID,
			"feed":        item.FeedTitle,
			"feed_url":    item.FeedURL,
			"title":       item.Title,
			"link":        item.Link,
			"description": item.Description,
			"published":   pub,
		})

	default:
		return nil, fmt.Errorf("unsupported webhook format %q", cfg.WebhookFormat)
	}
}

func sendWebhook(ctx context.Context, client *http.Client, cfg Config, item Item) error {
	body, err := buildWebhookPayload(cfg, item)
	if err != nil {
		return err
	}

	var lastErr error
	for attempt := 1; attempt <= maxWebhookTry; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.WebhookURL, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("User-Agent", cfg.UserAgent)

		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			if err := sleepCtx(ctx, time.Duration(attempt)*time.Second); err != nil {
				return err
			}
			continue
		}
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return nil
		}

		lastErr = fmt.Errorf("webhook HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
		if resp.StatusCode == http.StatusTooManyRequests {
			wait := parseRetryAfter(resp.Header.Get("Retry-After"), respBody)
			if err := sleepCtx(ctx, wait); err != nil {
				return err
			}
			continue
		}
		if resp.StatusCode >= 500 {
			if err := sleepCtx(ctx, time.Duration(attempt)*time.Second); err != nil {
				return err
			}
			continue
		}
		return lastErr
	}
	return lastErr
}

func parseRetryAfter(header string, body []byte) time.Duration {
	if s := strings.TrimSpace(header); s != "" {
		if secs, err := strconv.ParseFloat(s, 64); err == nil && secs > 0 {
			return time.Duration(secs*1000)*time.Millisecond + 100*time.Millisecond
		}
	}
	var rl struct {
		RetryAfter float64 `json:"retry_after"`
	}
	if json.Unmarshal(body, &rl) == nil && rl.RetryAfter > 0 {
		return time.Duration(rl.RetryAfter*1000)*time.Millisecond + 100*time.Millisecond
	}
	return 2 * time.Second
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// --- State Persistence ---

func seenKey(feedURL, itemID string) string {
	return feedURL + "|" + itemID
}

func loadState(path string) (*State, error) {
	st := &State{
		Feeds: make(map[string]bool),
		Seen:  make(map[string]int64),
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return st, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, st); err != nil {
		return nil, err
	}
	if st.Feeds == nil {
		st.Feeds = make(map[string]bool)
	}
	if st.Seen == nil {
		st.Seen = make(map[string]int64)
	}
	return st, nil
}

func saveState(path string, st *State) error {
	if len(st.Seen) > maxSeenItems {
		type kv struct {
			k string
			t int64
		}
		entries := make([]kv, 0, len(st.Seen))
		for k, t := range st.Seen {
			entries = append(entries, kv{k: k, t: t})
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].t < entries[j].t })
		for _, e := range entries[:len(entries)-maxSeenItems] {
			delete(st.Seen, e.k)
		}
	}

	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}

	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
