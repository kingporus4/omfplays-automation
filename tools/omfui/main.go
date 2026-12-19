// omfui — plain, structured terminal output for the omfplays pipeline.
// No color codes and no emojis: the batch file sets a black terminal with white text.
//
// Usage:
//
//	omfui banner      print the login banner
//	omfui status      print the simple status
//	omfui run         banner + status
//	omfui version     print the UI version
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const version = "2.7"
const lineW = 70

type Snapshot struct {
	Node      string   `json:"node"`
	Paused    bool     `json:"paused"`
	NowIST    string   `json:"now_ist"`
	DiskFree  float64  `json:"disk_free_gb"`
	Attention []string `json:"attention"`
	Raw       struct {
		Total       int     `json:"total"`
		FootageMin  float64 `json:"footage_min"`
		SlicesTotal int     `json:"slices_total"`
		SlicesUsed  int     `json:"slices_used"`
		SlicesLeft  int     `json:"slices_left"`
		ShortSecs   int     `json:"short_secs"`
		BatchesLeft int     `json:"batches_left"`
		PerBatch    int     `json:"per_batch"`
		Dir         bool    `json:"dir"`
	} `json:"raw"`
	Shorts struct {
		Pending     int `json:"pending"`
		Ready       int `json:"ready"`
		PostedToday int `json:"posted_today"`
		SlotsTotal  int `json:"slots_total"`
	} `json:"shorts"`
	Manifest struct {
		Total int `json:"total"`
		Today int `json:"today"`
	} `json:"manifest"`
	SlotsToday []Slot `json:"slots_today"`
	Lock       struct {
		Present bool    `json:"present"`
		Node    string  `json:"node"`
		AgeMin  float64 `json:"age_min"`
	} `json:"lock"`
		Checker struct {
		Checked        bool   `json:"checked"`
		LastCheckIST   string `json:"last_check_ist"`
		DownloadsOk    bool   `json:"downloads_ok"`
		DownloadsDetail string `json:"downloads_detail"`
		DownloadsAction string `json:"downloads_action"`
		ReelsProcessed  bool   `json:"reels_processed"`
		ReelsDetail     string `json:"reels_detail"`
		ReelsAction     string `json:"reels_action"`
		GithubPushed    bool   `json:"github_pushed"`
		GithubDetail    string `json:"github_detail"`
		GithubAction    string `json:"github_action"`
		LastResult      string `json:"last_result"`
		Count           int    `json:"count"`
	} `json:"checker"`
}

type Slot struct {
	Time       string `json:"time"`
	Label      string `json:"label"`
	Owner      string `json:"owner"`
	State      string `json:"state"`
	By         string `json:"by"`
	Short      string `json:"short"`
	OverdueMin int    `json:"overdue_min"`
}

func hasConfig(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "config.json"))
	return err == nil
}

func projectRoot() string {
	cwd, _ := os.Getwd()
	if hasConfig(cwd) {
		return cwd
	}
	if exe, err := os.Executable(); err == nil {
		dir := filepath.Dir(exe)
		for i := 0; i < 5; i++ {
			if hasConfig(dir) {
				return dir
			}
			dir = filepath.Dir(dir)
		}
	}
	return cwd
}

func pythonBin() string {
	for _, name := range []string{"python", "python3", "py"} {
		if p, err := exec.LookPath(name); err == nil {
			return p
		}
	}
	return "python"
}

func loadSnapshot(root string) (*Snapshot, error) {
	cmd := exec.Command(pythonBin(), "pipeline_status.py", "--json")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "PYTHONIOENCODING=utf-8", "PYTHONUTF8=1")
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	var snap Snapshot
	if err := json.Unmarshal(out, &snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

func rule() string {
	return strings.Repeat("=", lineW)
}

func heading(s string) {
	fmt.Println()
	fmt.Println(s)
	fmt.Println(strings.Repeat("-", lineW))
}

func kv(k, v string) {
	fmt.Printf("  %-16s : %s\n", k, v)
}

func ascii(s string) string {
	s = strings.ReplaceAll(s, "—", "-")
	s = strings.ReplaceAll(s, "×", "x")
	return s
}

func printBanner() {
	now := time.Now().Format("2006-01-02 15:04:05")
	node := "LOCAL"
	if v := os.Getenv("PIPELINE_NODE"); v != "" {
		node = strings.ToUpper(v)
	}
	fmt.Println()
	fmt.Println("+" + strings.Repeat("=", lineW-2) + "+")
	fmt.Printf("|  %-*s|\n", lineW-5, "OMFPLAYS  |  Startup Checker and Processor")
	fmt.Println("+" + strings.Repeat("=", lineW-2) + "+")
	fmt.Printf("  %-10s : %s\n", "time", now)
	fmt.Printf("  %-10s : %s\n", "node", node)
	fmt.Printf("  %-10s : 1 check  2 build reels for day N+1  3 push to GitHub\n", "steps")
	fmt.Printf("  %-10s : GitHub Actions only - local never uploads\n", "upload")
	fmt.Println()
}

// runDecision explains what the local startup run will do.
func runDecision(s *Snapshot) (bool, string) {
	if s.Paused {
		return false, "automation is PAUSED - set paused=false in config.json to start"
	}
	daily := s.Raw.PerBatch
	if daily <= 0 {
		daily = 5
	}
	ready := s.Shorts.Ready
	if ready >= daily {
		return false, fmt.Sprintf("%d reel(s) ready with captions + thumbnails for the next GitHub upload day (goal %d per day) - no build needed", ready, daily)
	}
	if s.Shorts.Pending > ready {
		return true, fmt.Sprintf("%d/%d ready, %d reel(s) missing caption or thumbnail - fix sidecars", ready, daily, s.Shorts.Pending-ready)
	}
	if !s.Raw.Dir || s.Raw.Total == 0 {
		return false, fmt.Sprintf("%d/%d ready, raw/ is empty - add footage by hand; nothing to build", ready, daily)
	}
	if s.Raw.SlicesLeft <= 0 {
		return false, fmt.Sprintf("%d/%d ready, raw has 0 slices of %ds left - add new footage", ready, daily, s.Raw.ShortSecs)
	}
	need := daily - ready
	build := need
	if build > s.Raw.SlicesLeft {
		build = s.Raw.SlicesLeft
	}
	return true, fmt.Sprintf("build up to %d reel(s) for the next upload day from %d slice(s) left, then captions, thumbnails and git push", build, s.Raw.SlicesLeft)
}

func printStatus() {
	snap, err := loadSnapshot(projectRoot())
	if err != nil {
		fmt.Println()
		fmt.Println("Could not read pipeline status: " + err.Error())
		return
	}

	daily := snap.Raw.PerBatch
	if daily <= 0 {
		daily = 5
	}
	totalSlots := snap.Shorts.SlotsTotal
	if totalSlots == 0 {
		totalSlots = len(snap.SlotsToday)
	}

	fmt.Println()
	fmt.Println(rule())
	fmt.Printf("  OMFPLAYS  |  %s  |  NODE %s\n", snap.NowIST, strings.ToUpper(snap.Node))
	fmt.Println(rule())

	// STATUS
	heading("STATUS")
	autoText := "ACTIVE"
	if snap.Paused {
		autoText = "PAUSED - set paused=false in config.json to start"
	}
	kv("automation", autoText)
	lockText := "free"
	if snap.Lock.Present {
		lockText = fmt.Sprintf("HELD by %s (%.0f min)", snap.Lock.Node, snap.Lock.AgeMin)
	}
	kv("lock", lockText)
	kv("disk free", fmt.Sprintf("%.1f GB", snap.DiskFree))
	kv("local does", "day N: build reels -> captions -> thumbnails -> git push (no upload)")
	kv("github does", "day N+1: GitHub Actions uploads the reels on the 5 slots")

	// CHECKER
	heading("CHECKER (last run)")
	if !snap.Checker.Checked {
		kv("last check", "never - run the startup bat to check")
	} else {
		kv("last check", fmt.Sprintf("%s  (%d check(s) saved)", snap.Checker.LastCheckIST, snap.Checker.Count))
		dl := "NO"
		if snap.Checker.DownloadsOk {
			dl = "YES"
		}
		kv("downloads", fmt.Sprintf("%s - %s", dl, ascii(snap.Checker.DownloadsDetail)))
		kv("download action", ascii(snap.Checker.DownloadsAction))
		reels := "NO"
		if snap.Checker.ReelsProcessed {
			reels = "YES"
		}
		kv("reels processed", fmt.Sprintf("%s - %s", reels, ascii(snap.Checker.ReelsDetail)))
		kv("reels action", ascii(snap.Checker.ReelsAction))
		gh := "NO"
		if snap.Checker.GithubPushed {
			gh = "YES"
		}
		kv("github pushed", fmt.Sprintf("%s - %s", gh, ascii(snap.Checker.GithubDetail)))
		kv("github action", ascii(snap.Checker.GithubAction))
	}

	// TODAY
	heading("TODAY")
	kv("slots posted", fmt.Sprintf("%d / %d", snap.Shorts.PostedToday, totalSlots))
	for _, s := range snap.SlotsToday {
		state := s.State
		switch s.State {
		case "posted":
			by := s.By
			if by == "" {
				by = s.Owner
			}
			state = fmt.Sprintf("posted by %s (%s)", strings.ToUpper(by), s.Short)
		case "missed":
			state = fmt.Sprintf("MISSED %dm | owner %s", s.OverdueMin, strings.ToUpper(s.Owner))
		case "due":
			state = fmt.Sprintf("due now | owner %s", strings.ToUpper(s.Owner))
		default:
			state = fmt.Sprintf("owner %s", strings.ToUpper(s.Owner))
		}
		fmt.Printf("  %s  %-36s  %s\n", s.Time, ascii(s.Label), state)
	}

	// RAW AND SHORTS
	heading("RAW AND SHORTS")
	kv("raw videos", fmt.Sprintf("%d (%.1fh of footage)", snap.Raw.Total, snap.Raw.FootageMin/60))
	kv("slices used", fmt.Sprintf("%d / %d", snap.Raw.SlicesUsed, snap.Raw.SlicesTotal))
	kv("slices left", fmt.Sprintf("%d x %ds  (~%d batch(es) of %d)",
		snap.Raw.SlicesLeft, snap.Raw.ShortSecs, snap.Raw.BatchesLeft, daily))
	kv("reels ready", fmt.Sprintf("%d  (goal %d per day, needs video + caption + thumbnail)", snap.Shorts.Ready, daily))
	kv("manifest", fmt.Sprintf("%d total, %d built today", snap.Manifest.Total, snap.Manifest.Today))

	// NEXT RUN
	heading("NEXT RUN")
	needed, reason := runDecision(snap)
	verdict := "NO"
	if needed {
		verdict = "YES"
	}
	kv("run needed", verdict)
	kv("reason", reason)

	// ATTENTION
	if len(snap.Attention) > 0 {
		heading("ATTENTION")
		for _, item := range snap.Attention {
			fmt.Println("  ! " + ascii(item))
		}
	}
	fmt.Println()
}

func main() {
	cmd := "status"
	if len(os.Args) > 1 {
		cmd = strings.ToLower(os.Args[1])
	}
	switch cmd {
	case "banner":
		printBanner()
	case "status":
		printStatus()
	case "run":
		printBanner()
		printStatus()
	case "version":
		fmt.Println("omfui " + version)
	default:
		fmt.Println("usage: omfui [banner|status|run|version]")
	}
}
