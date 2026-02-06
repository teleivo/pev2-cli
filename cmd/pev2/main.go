package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"pev2-cli/watch"
)

var errFlagParse = errors.New("failed to parse flags")

func main() {
	code, err := run(os.Args[1:], os.Stdout, os.Stderr)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "error: %v\n", err)
	}
	os.Exit(code)
}

func run(args []string, wOut, wErr io.Writer) (int, error) {
	if len(args) == 0 {
		printUsage(wErr)
		return 2, nil
	}

	switch args[0] {
	case "watch":
		return runWatch(args[1:], wOut, wErr)
	case "-h", "--help", "help":
		printUsage(wOut)
		return 0, nil
	default:
		_, _ = fmt.Fprintf(wErr, "unknown command: %s\n", args[0])
		printUsage(wErr)
		return 2, nil
	}
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: pev2 <command> [arguments]")
	_, _ = fmt.Fprintln(w, "")
	_, _ = fmt.Fprintln(w, "commands:")
	_, _ = fmt.Fprintln(w, "  watch    watch a plan file and visualize it in the browser")
	_, _ = fmt.Fprintln(w, "")
	_, _ = fmt.Fprintln(w, "run 'pev2 <command> -h' for help on a command")
}

func runWatch(args []string, wOut, wErr io.Writer) (int, error) {
	flags := flag.NewFlagSet("watch", flag.ContinueOnError)
	flags.SetOutput(wErr)
	flags.Usage = func() {
		_, _ = fmt.Fprintln(wErr, "usage: pev2 watch [flags] <plan-file>")
		_, _ = fmt.Fprintln(wErr, "")
		_, _ = fmt.Fprintln(wErr, "Watch a PostgreSQL execution plan file and visualize it using pev2.")
		_, _ = fmt.Fprintln(wErr, "Supports both JSON (EXPLAIN ANALYZE FORMAT JSON) and text format plans.")
		_, _ = fmt.Fprintln(wErr, "")
		_, _ = fmt.Fprintln(wErr, "flags:")
		flags.PrintDefaults()
	}
	query := flags.String("query", "", "optional SQL query file")
	port := flags.String("port", "0", "HTTP server port (0 for a random available port)")
	debug := flags.Bool("debug", false, "enable debug logging")

	err := flags.Parse(args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0, nil
		}
		return 2, errFlagParse
	}
	if flags.NArg() != 1 {
		flags.Usage()
		return 2, nil
	}
	planFile := flags.Arg(0)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	w, err := watch.New(watch.Config{
		PlanFile:  planFile,
		QueryFile: *query,
		Port:      *port,
		Debug:     *debug,
		Stdout:    wOut,
		Stderr:    wErr,
	})
	if err != nil {
		return 1, err
	}
	err = w.Watch(ctx)
	if err != nil {
		return 1, err
	}
	return 0, nil
}
