package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"ddia/hw1/internal/grafanaapi"
	"ddia/hw1/internal/observe"
	"github.com/grafana/grafana-foundation-sdk/go/dashboard"
	"github.com/grafana/grafana-foundation-sdk/go/prometheus"
	"github.com/grafana/grafana-foundation-sdk/go/timeseries"
)

func ptr(s string) *string { return &s }

var source = dashboard.DataSourceRef{Type: ptr("prometheus"), Uid: ptr("victoria")}

func selector(name, query string) *dashboard.QueryVariableBuilder {
	return dashboard.NewQueryVariableBuilder(name).Datasource(source).Query(dashboard.StringOrMap{String: &query}).
		Multi(true).IncludeAll(true).AllValue(".*").Current(dashboard.VariableOption{
		Text: dashboard.StringOrArrayOfString{String: ptr("All")}, Value: dashboard.StringOrArrayOfString{String: ptr("$__all")},
	}).Refresh(dashboard.VariableRefreshOnDashboardLoad)
}

type series struct{ legend, expr string }

func panel(title, unit string, col, row int, targets ...series) *timeseries.PanelBuilder {
	p := timeseries.NewPanelBuilder().Title(title).Unit(unit).Datasource(source).
		GridPos(dashboard.GridPos{X: uint32(col * 8), Y: uint32(5 + row * 7), W: 8, H: 7})
	for i, t := range targets {
		p.WithTarget(prometheus.NewDataqueryBuilder().RefId(string(rune('A' + i))).Datasource(source).Range().Expr(t.expr).LegendFormat(t.legend))
	}
	return p
}
func generate(routes observe.Routes) (dashboard.Dashboard, error) {
	board := dashboard.NewDashboardBuilder(routes.Deployment+" · HTTP").Uid("notes-http").Readonly().Time("now-5m", "now").Refresh("5s")
	service := "deployment=" + strconv.Quote(routes.Deployment)
	dc := `dc=~"${dc:regex}"`
	pod := `pod=~"${pod:regex}"`
	board.WithVariable(selector("dc", "label_values(http_requests_total{"+service+"}, dc)"))
	board.WithVariable(selector("pod", "label_values(http_requests_total{"+service+","+dc+"}, pod)"))
	total := "sum(rate(http_requests_total{" + strings.Join([]string{service, dc, pod}, ",") + "}[30s]))"
	board.WithPanel(panel("Общая нагрузка · RPS", "reqps", 0, 0, series{"запросов/с", total}).
		GridPos(dashboard.GridPos{W: 24, H: 5}))
	for row, h := range routes.Handlers {
		labels := strings.Join([]string{service, dc, pod, "handler=" + strconv.Quote(h)}, ",")
		buckets := "sum by (le) (rate(http_request_duration_seconds_bucket{" + labels + "}[1m]))"
		var latency []series
		for _, q := range []int{50, 75, 90, 95, 99} {
			latency = append(latency, series{fmt.Sprintf("p%d", q), fmt.Sprintf("histogram_quantile(%.2f, %s)", float64(q)/100, buckets)})
		}
		board.WithPanel(panel(h+" · Latency", "s", 0, row, latency...))
		board.WithPanel(panel(h+" · Traffic", "reqps", 1, row, series{"requests/s", "sum(rate(http_requests_total{" + labels + "}[1m]))"}))
		board.WithPanel(panel(h+" · Errors", "reqps", 2, row, series{"HTTP {{status}}", "sum by (status) (rate(http_requests_total{" + labels + `,status=~"[45].."}[1m]))`}))
	}
	return board.Build()
}
func main() {
	app := flag.String("app", "http://api-1:8080", "application URL")
	grafana := flag.String("grafana", "http://grafana:3000", "Grafana URL")
	tokenFile := flag.String("token-file", "/run/generator/token", "Grafana service account token file")
	flag.Parse()
	client := http.Client{Timeout: 10 * time.Second}
	res, err := client.Get(strings.TrimRight(*app, "/") + "/routes")
	if err != nil {
		log.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		log.Fatalf("discover routes: %s", res.Status)
	}
	var routes observe.Routes
	if err := json.NewDecoder(res.Body).Decode(&routes); err != nil {
		log.Fatal(err)
	}
	if routes.Deployment == "" || len(routes.Handlers) == 0 {
		log.Fatal("empty route catalog")
	}
	board, err := generate(routes)
	if err != nil {
		log.Fatal(err)
	}
	token, err := os.ReadFile(*tokenFile)
	if err != nil {
		log.Fatal(err)
	}
	api := grafanaapi.Client{URL: strings.TrimRight(*grafana, "/"), Token: strings.TrimSpace(string(token))}
	var result struct{ URL string }
	err = api.Call("POST", "dashboards/db", map[string]any{"dashboard": board, "overwrite": true}, &result)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(result.URL)
}
