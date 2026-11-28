// Command weave-fleet provisions and manages Cloud Shell burst nodes: one
// shell per Google account, all driven from this machine. No billing, no
// local CPU — the shells do the work, the Mac just orchestrates over SSH.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "add":
		err = cmdAdd(args)
	case "ls", "list":
		err = cmdLs(args)
	case "up":
		err = cmdUp(args)
	case "ssh":
		err = cmdSsh(args)
	case "down":
		err = cmdDown(args)
	case "logs":
		err = cmdLogs(args)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", cmd)
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Println(`weave-fleet — Cloud Shell burst nodes, one per Google account.

  weave-fleet add <name> <account>      register a shell (e.g. add cs1 you@gmail.com)
  weave-fleet ls                        list registered shells + reachability
  weave-fleet up --join <token>         install binaries, join each shell, approve, serve
  weave-fleet ssh <name> -- <cmd>       run a command on a shell
  weave-fleet logs <name>               tail the agent log on a shell
  weave-fleet down <name>|all           stop the agent on shell(s)

Binaries come from this machine (GOOS/GOARCH matched per shell), so the
Mac only compiles — all heavy work happens in the cloud.`)
}

type Shell struct {
	Name       string `json:"name"`
	Account    string `json:"account"`
	RemoteHome string `json:"remote_home,omitempty"`
}

// Env prefixes a remote command with the shell's home override, if any.
func (s *Shell) Env() string {
	if s.RemoteHome != "" {
		return "HOME=" + s.RemoteHome + " "
	}
	return ""
}

// Remote expands a ~/.weave-relative path for scp (which does not see $HOME overrides).
func (s *Shell) Remote(p string) string {
	if s.RemoteHome != "" {
		return strings.TrimSuffix(s.RemoteHome, "/") + "/" + strings.TrimPrefix(p, "~/")
	}
	return p
}

type Fleet struct {
	Shells []Shell `json:"shells"`
}

func fleetPath() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".weave", "fleet.json")
}

func loadFleet() (*Fleet, error) {
	f := &Fleet{}
	b, err := os.ReadFile(fleetPath())
	if err != nil {
		if os.IsNotExist(err) {
			return f, nil
		}
		return nil, err
	}
	return f, json.Unmarshal(b, f)
}

func (f *Fleet) save() error {
	b, _ := json.MarshalIndent(f, "", "  ")
	return os.WriteFile(fleetPath(), b, 0o600)
}

func (f *Fleet) get(name string) (*Shell, error) {
	for i := range f.Shells {
		if f.Shells[i].Name == name {
			return &f.Shells[i], nil
		}
	}
	return nil, fmt.Errorf("no shell %q; see `weave-fleet ls`", name)
}

// sshFlags disables host-key checking: shell VMs are recycled with fresh
// keys on reused tunnel ports, so pinned keys only cause false alarms.
var sshFlags = []string{
	"--ssh-flag=-o", "--ssh-flag=StrictHostKeyChecking=no",
	"--ssh-flag=-o", "--ssh-flag=UserKnownHostsFile=/dev/null",
}

// gcloud runs the gcloud CLI.
func gcloud(args ...string) (string, error) {
	cmd := exec.Command("gcloud", args...)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("gcloud %s: %v\n%s", strings.Join(args, " "), err, errb.String())
	}
	return out.String(), nil
}

// ShellSSH runs a command on the shell and returns combined output.
func (s *Shell) SSH(command string) (string, error) {
	args := append([]string{"cloud-shell", "ssh", "--account=" + s.Account, "--authorize-session"},
		append(sshFlags, "--command="+command, "--quiet")...)
	return gcloud(args...)
}

// ShellCp copies a local path to the shell, retrying the flaky tunnel.
func (s *Shell) SCP(local, remote string) error {
	var err error
	for i := 0; i < 3; i++ {
		args := append([]string{"cloud-shell", "scp", "--account=" + s.Account},
			append(scpFlags(), "localhost:"+local, "cloudshell:"+remote, "--quiet")...)
		_, err = gcloud(args...)
		if err == nil {
			return nil
		}
		time.Sleep(time.Duration(3*(i+1)) * time.Second)
	}
	return err
}

func scpFlags() []string {
	return []string{
		"--scp-flag=-o", "--scp-flag=StrictHostKeyChecking=no",
		"--scp-flag=-o", "--scp-flag=UserKnownHostsFile=/dev/null",
	}
}

func cmdAdd(args []string) error {
	fs := flag.NewFlagSet("add", flag.ExitOnError)
	home := fs.String("home", "", "remote home for weave data (default: the shell $HOME; use /tmp/whome when $HOME is full)")
	_ = fs.Parse(args)
	if fs.NArg() != 2 {
		return fmt.Errorf("usage: weave-fleet add <name> <google-account> [--home DIR]")
	}
	f, err := loadFleet()
	if err != nil {
		return err
	}
	for _, s := range f.Shells {
		if s.Name == fs.Arg(0) {
			return fmt.Errorf("shell %q already registered", fs.Arg(0))
		}
	}
	f.Shells = append(f.Shells, Shell{Name: fs.Arg(0), Account: fs.Arg(1), RemoteHome: *home})
	if err := f.save(); err != nil {
		return err
	}
	fmt.Printf("registered shell %q (%s)\n", fs.Arg(0), fs.Arg(1))
	out, err := (&Shell{Name: fs.Arg(0), Account: fs.Arg(1)}).SSH("echo SHELL_OK; uname -m; nproc")
	if err != nil {
		return fmt.Errorf("registered, but the shell is unreachable: %w", err)
	}
	fmt.Print(out)
	return nil
}

func cmdLs(args []string) error {
	_ = args
	f, err := loadFleet()
	if err != nil {
		return err
	}
	if len(f.Shells) == 0 {
		fmt.Println("no shells. add one: weave-fleet add cs1 you@gmail.com")
		return nil
	}
	for _, s := range f.Shells {
		out, err := s.SSH("echo OK; uname -m; nproc; free -g | sed -n 2p")
		if err != nil {
			fmt.Printf("%-8s %-28s UNREACHABLE: %v\n", s.Name, s.Account, firstLine(err.Error()))
			continue
		}
		fmt.Printf("%-8s %-28s %s\n", s.Name, s.Account, strings.ReplaceAll(strings.TrimSpace(out), "\n", " "))
	}
	return nil
}

func firstLine(s string) string {
	if i := strings.Index(s, "\n"); i >= 0 {
		return s[:i]
	}
	return s
}

func cmdSsh(args []string) error {
	fs := flag.NewFlagSet("ssh", flag.ExitOnError)
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		return fmt.Errorf("usage: weave-fleet ssh <name> -- <command>")
	}
	f, err := loadFleet()
	if err != nil {
		return err
	}
	s, err := f.get(fs.Arg(0))
	if err != nil {
		return err
	}
	rest := strings.Join(fs.Args()[1:], " ")
	if rest == "" {
		rest = "bash -l"
	}
	out, err := s.SSH(s.Env() + rest)
	fmt.Print(out)
	return err
}

func cmdLogs(args []string) error {
	fs := flag.NewFlagSet("logs", flag.ExitOnError)
	_ = fs.Parse(args)
	if fs.NArg() != 1 {
		return fmt.Errorf("usage: weave-fleet logs <name>")
	}
	f, err := loadFleet()
	if err != nil {
		return err
	}
	s, err := f.get(fs.Arg(0))
	if err != nil {
		return err
	}
	out, _ := s.SSH(s.Env() + "tail -40 ~/.weave/agent.log 2>/dev/null || echo 'no agent log yet'")
	fmt.Print(out)
	return nil
}

func cmdDown(args []string) error {
	fs := flag.NewFlagSet("down", flag.ExitOnError)
	_ = fs.Parse(args)
	if fs.NArg() != 1 {
		return fmt.Errorf("usage: weave-fleet down <name>|all")
	}
	f, err := loadFleet()
	if err != nil {
		return err
	}
	targets := f.Shells
	if fs.Arg(0) != "all" {
		s, err := f.get(fs.Arg(0))
		if err != nil {
			return err
		}
		targets = []Shell{*s}
	}
	for _, s := range targets {
		out, err := s.SSH("pkill -f '[w]eave serve'; pkill -f '[w]eave join'; sleep 1; pgrep -f '[w]eave (serve|join)' >/dev/null && echo STILL_RUNNING || echo stopped")
		fmt.Printf("%s: %s (err=%v)\n", s.Name, strings.TrimSpace(out), err)
		_ = time.Now()
	}
	return nil
}
