package main

import (
	"flag"
	"fmt"
	"path/filepath"

	"github.com/parithosh-varma/weave/internal/config"
	"github.com/parithosh-varma/weave/internal/raftx"
)

func cmdRecover(args []string) error {
	fs := flag.NewFlagSet("recover", flag.ExitOnError)
	_ = fs.Parse(args)
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	fmt.Println("forcing raft configuration to single voter (this node)...")
	fmt.Println("only do this on ONE node — the one with the freshest state.")
	if err := raftx.Recover(filepath.Join(cfg.DataDir, "raft"), cfg.NodeID); err != nil {
		return fmt.Errorf("recover: %w", err)
	}
	fmt.Println("done. restart the agent with `weave serve`.")
	return nil
}
