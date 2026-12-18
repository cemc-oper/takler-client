// Watch installed public versions without loading the scheduling core.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/cemc-oper/takler-client/common"
)

func watch(ctx context.Context) error {
	host := flag.String("host", "localhost", "server host")
	port := flag.String("port", "33083", "server port")
	transport := flag.String("transport", "grpc", "grpc or http")
	scope := flag.String("scope", "/", "subtree root")
	flag.Parse()
	client, err := common.NewTaklerServiceClient(*host, *port, *transport, common.SecurityLevels{})
	if err != nil {
		return err
	}
	reader, err := client.OpenMonitor(ctx, common.MonitorOptions{
		Selection: common.MonitorSelection{ScopePath: *scope},
		OnUpdate: func(st common.MonitorStatus, _ *common.MonitorView) {
			if st.Stale && st.Reason != "" && st.Pages <= 1 {
				fmt.Fprintln(os.Stderr, st.State, st.Reason)
			}
		},
	})
	if err != nil {
		return err
	}
	defer reader.Close()
	initial, stop := context.WithTimeout(ctx, 45*time.Second)
	view, err := reader.WaitReady(initial)
	stop()
	for err == nil {
		root, _ := view.Node(*scope)
		fmt.Printf("tree=%d observation=%d nodes=%d root=%s status=%s\n", view.Position().Tree, view.Position().Observation, view.Len(), root.Path, root.Status)
		view, err = reader.WaitNext(ctx, view)
	}
	return err
}
func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	if err := watch(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
