// Command kvctl is a command-line client for raft-kv-store.
//
//	kvctl [-endpoints url,...] get <key> [-consistency index|lease|follower|follower-lease|log|stale]
//	kvctl put <key> <value>
//	kvctl append <key> <value>
//	kvctl delete <key>
//	kvctl cas <key> <expected|-> <new>     ("-" means "key must not exist")
//	kvctl txn [json]                       (atomic transaction; JSON from stdin if omitted)
//	kvctl [-limit n] list [prefix]     (keys in order; "key<TAB>value" per line)
//	kvctl [-from index] watch [prefix] (stream changes until interrupted)
//	kvctl status
//	kvctl members
//	kvctl add-member <id> <url>   (the server must be running with -join)
//	kvctl remove-member <id>
//	kvctl transfer-leader [id]    (default: the most up-to-date voter)
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/mananbatraa/raft-kv-store/client"
	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/server"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "kvctl:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("kvctl", flag.ContinueOnError)
	defEndpoints := os.Getenv("KV_ENDPOINTS")
	if defEndpoints == "" {
		defEndpoints = "http://localhost:8081,http://localhost:8082,http://localhost:8083"
	}
	endpoints := fs.String("endpoints", defEndpoints, "comma-separated node URLs (KV_ENDPOINTS)")
	timeout := fs.Duration("timeout", 10*time.Second, "overall request timeout")
	consistency := fs.String("consistency", "index", "read consistency: index, lease, follower, follower-lease, log or stale")
	limit := fs.Int("limit", 0, "list: page size (default 1000)")
	from := fs.Uint64("from", 0, "watch: first log index to report (default: from now)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if len(rest) == 0 {
		fs.Usage()
		return fmt.Errorf("missing command")
	}
	eps := strings.Split(*endpoints, ",")
	c, err := client.New(eps)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	need := func(n int) error {
		if len(rest) != n+1 {
			return fmt.Errorf("%s takes %d argument(s)", rest[0], n)
		}
		return nil
	}
	switch rest[0] {
	case "list":
		if len(rest) > 2 {
			return fmt.Errorf("list takes at most 1 argument")
		}
		prefix := ""
		if len(rest) == 2 {
			prefix = rest[1]
		}
		opts := client.ListOptions{Prefix: prefix, Limit: *limit, Consistency: client.Consistency(*consistency)}
		n := 0
		for {
			page, err := c.ListPage(ctx, opts)
			if err != nil {
				return err
			}
			for _, it := range page.Items {
				fmt.Printf("%s\t%s\n", it.Key, it.Value)
			}
			n += len(page.Items)
			if !page.More || len(page.Items) == 0 {
				fmt.Fprintf(os.Stderr, "%d keys (index %d)\n", n, page.Index)
				return nil
			}
			opts.After = page.Items[len(page.Items)-1].Key
		}
	case "watch":
		if len(rest) > 2 {
			return fmt.Errorf("watch takes at most 1 argument")
		}
		prefix := ""
		if len(rest) == 2 {
			prefix = rest[1]
		}
		// A watch runs until interrupted, not for -timeout.
		wctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		cons := client.Consistency(*consistency)
		if cons == client.Linearizable {
			cons = client.Follower // start the watch on any node
		}
		w := c.Watch(wctx, prefix, client.WatchOptions{From: *from, Consistency: cons})
		for e := range w.Events() {
			fmt.Printf("%d\t%s\t%s\t%s\n", e.Index, e.Type, e.Key, e.Value)
		}
		if err := w.Err(); err != nil && wctx.Err() == nil {
			return err
		}
	case "get":
		if err := need(1); err != nil {
			return err
		}
		v, found, err := c.Get(ctx, rest[1], client.Consistency(*consistency))
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("key %q not found", rest[1])
		}
		fmt.Println(v)
	case "put":
		if err := need(2); err != nil {
			return err
		}
		if err := c.Put(ctx, rest[1], rest[2]); err != nil {
			return err
		}
		fmt.Println("OK")
	case "append":
		if err := need(2); err != nil {
			return err
		}
		v, err := c.Append(ctx, rest[1], rest[2])
		if err != nil {
			return err
		}
		fmt.Println(v)
	case "delete":
		if err := need(1); err != nil {
			return err
		}
		existed, err := c.Delete(ctx, rest[1])
		if err != nil {
			return err
		}
		fmt.Println(map[bool]string{true: "deleted", false: "not found"}[existed])
	case "cas":
		if err := need(3); err != nil {
			return err
		}
		var expected *string
		if rest[2] != "-" {
			expected = &rest[2]
		}
		swapped, v, err := c.CAS(ctx, rest[1], expected, rest[3])
		if err != nil {
			return err
		}
		if !swapped {
			return fmt.Errorf("cas failed; current value %q", v)
		}
		fmt.Println("OK")
	case "txn":
		if len(rest) > 2 {
			return fmt.Errorf("txn takes at most 1 argument")
		}
		var in io.Reader = os.Stdin
		if len(rest) == 2 {
			in = strings.NewReader(rest[1])
		}
		var txn kv.Txn
		dec := json.NewDecoder(in)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&txn); err != nil {
			return fmt.Errorf("transaction JSON: %w", err)
		}
		resp, err := c.Txn(ctx, txn, client.Consistency(*consistency))
		if err != nil {
			return err
		}
		out := json.NewEncoder(os.Stdout)
		out.SetIndent("", "  ")
		return out.Encode(resp)
	case "status":
		for _, ep := range eps {
			st, err := c.Status(ctx, ep)
			if err != nil {
				fmt.Printf("%s: %v\n", ep, err)
				continue
			}
			fmt.Printf("%s: %s", ep, st)
		}
	case "members", "add-member", "remove-member", "transfer-leader":
		var resp *server.MembersResponse
		switch rest[0] {
		case "members":
			err = need(0)
			if err == nil {
				resp, err = c.Members(ctx)
			}
		case "add-member":
			err = need(2)
			if err == nil {
				resp, err = c.AddMember(ctx, rest[1], rest[2])
			}
		case "transfer-leader":
			if len(rest) > 2 {
				return fmt.Errorf("transfer-leader takes at most 1 argument")
			}
			target := ""
			if len(rest) == 2 {
				target = rest[1]
			}
			resp, err = c.TransferLeadership(ctx, target)
		default:
			err = need(1)
			if err == nil {
				resp, err = c.RemoveMember(ctx, rest[1])
			}
		}
		if err != nil {
			return err
		}
		for _, m := range resp.Members {
			role := "follower"
			if m.ID == resp.LeaderID {
				role = "leader"
			}
			fmt.Printf("%s\t%s\t%s\n", m.ID, role, m.Addr)
		}
	default:
		return fmt.Errorf("unknown command %q", rest[0])
	}
	return nil
}
