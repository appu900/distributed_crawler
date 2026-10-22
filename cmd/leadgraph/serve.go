package main

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/appu/leadgraph/internal/pipeline"
	"github.com/appu/leadgraph/internal/prospect"
)

func (a *app) prospectService(p *pipeline.Pipeline) (*prospect.Service, error) {
	q, ok := p.Graph.(prospect.Querier)
	if !ok {
		return nil, errors.New("serve: the graph store cannot run queries")
	}
	cfg := a.cfg.Prospect
	var profiler prospect.Profiler = prospect.NewClaude(cfg.Claude)
	if cfg.Profiler == "ollama" {
		profiler = prospect.NewOllama(cfg.Ollama)
		a.log.Info("profiling customers with a local model", "url", cfg.Ollama.URL, "model", cfg.Ollama.Model)
	}
	svc := &prospect.Service{
		Cfg: cfg, RDB: p.RDB, Prefix: a.cfg.Redis.KeyPrefix, Dir: &prospect.Neo4jDirectory{Q: q},
		Crawler: p.Frontier, Blob: p.Blob, Profiler: profiler,
		Blocked: p.Suppress.DomainBlocked, Log: a.log.With("component", "prospect"),
	}
	if cfg.Places.APIKey != "" {
		svc.Sources = append(svc.Sources, prospect.NewPlaces(cfg.Places))
	}
	if cfg.Brave.APIKey != "" {
		svc.Sources = append(svc.Sources, prospect.NewBrave(cfg.Brave))
	}
	if len(svc.Sources) == 0 {
		a.log.Warn("no discovery source configured: targets come from the graph only " +
			"(set LEADGRAPH_PROSPECT_PLACES_API_KEY and/or LEADGRAPH_PROSPECT_BRAVE_API_KEY)")
	}
	if cfg.APIKey == "" {
		a.log.Warn("prospect.api_key is empty: the API accepts unauthenticated requests, each of which can spend model and search credits")
	}
	return svc, nil
}

func (a *app) serveCmd() *cobra.Command {
	var withPipeline bool
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the prospecting HTTP API (and, with --pipeline, every crawl stage)",
		Long: `Run the prospecting HTTP API. Crawls requested by jobs are queued on the
frontier, so fetch, parse, resolve and write stages must be running somewhere:
pass --pipeline to run them in this process.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return a.serve(cmd.Context(), "serve", need{blob: true, graph: true}, withPipeline, func(ctx context.Context, p *pipeline.Pipeline) error {
				svc, err := a.prospectService(p)
				if err != nil {
					return err
				}
				srv := &http.Server{
					Addr: a.cfg.Prospect.ListenAddr, Handler: prospect.Handler(svc, a.cfg.Prospect.APIKey, a.log),
					ReadHeaderTimeout: 10 * time.Second,
				}
				ctx, cancel := context.WithCancel(ctx)
				defer cancel()
				var wg sync.WaitGroup
				errc := make(chan error, 3)
				run := func(f func(context.Context) error) {
					wg.Add(1)
					go func() {
						defer wg.Done()
						if err := f(ctx); err != nil && !errors.Is(err, context.Canceled) {
							errc <- err
							cancel()
						}
					}()
				}
				run(svc.Run)
				if withPipeline {
					run(p.RunAll)
				}
				run(func(context.Context) error {
					if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
						return err
					}
					return nil
				})
				a.log.Info("prospect API listening; open it in a browser for the web app", "addr", a.cfg.Prospect.ListenAddr, "pipeline", withPipeline)
				<-ctx.Done()
				sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer scancel()
				_ = srv.Shutdown(sctx)
				wg.Wait()
				close(errc)
				var errs []error
				for err := range errc {
					errs = append(errs, err)
				}
				return errors.Join(errs...)
			})
		},
	}
	cmd.Flags().BoolVar(&withPipeline, "pipeline", false, "also run every crawl stage in this process")
	return cmd
}
