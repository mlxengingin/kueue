package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	var (
		checkName   = flag.String("check-name", "rise-physical-gpu-check", "AdmissionCheck name handled by this controller")
		ctrlName    = flag.String("controller-name", defaultControllerName, "Expected spec.controllerName of the AdmissionCheck (empty = do not verify)")
		namespace   = flag.String("namespace", "", "Only watch Workloads in this namespace (empty = all namespaces)")
		promURL     = flag.String("prometheus-url", "http://rancher-monitoring-prometheus.cattle-monitoring-system.svc.cluster.local:9090", "Prometheus base URL")
		promQuery   = flag.String("prometheus-query", "DCGM_FI_DEV_FB_USED", "PromQL returning per-GPU framebuffer used (MiB) with a 'node' label")
		freeFB      = flag.Float64("free-fb-mib", 1.0, "A GPU with framebuffer used below this value (MiB) is considered physically free")
		interval    = flag.Duration("interval", 10*time.Second, "Polling interval")
		labelKey    = flag.String("node-label-key", "gpu-node", "Node label key injected into podSetUpdates nodeSelector")
		grace       = flag.Duration("reservation-grace", 10*time.Minute, "Scheduled GPU pods younger than this (since start) are treated as not yet visible in Prometheus")
		maxAge      = flag.Duration("metric-max-age", 5*time.Minute, "Ignore DCGM samples older than this (0 = disable)")
		queues      = flag.String("cluster-queues", "", "Comma-separated ClusterQueues to manage (empty = all)")
		listen      = flag.String("listen", ":8080", "Health probe listen address")
		kubeconfig  = flag.String("kubeconfig", "", "Path to kubeconfig (out-of-cluster)")
		promTimeout = flag.Duration("prometheus-timeout", 8*time.Second, "Prometheus HTTP timeout")
		gpuRes      = flag.String("gpu-resources", "nvidia.com/gpu=1,"+qgpuCoreResource+"=100", "Comma-separated GPU extended resources as name=unitsPerGPU, checked in order")
		capK8s      = flag.Bool("cap-free-by-k8s-allocation", false, "Cap physically free GPUs per node by GPUs not allocated to Pods in Kubernetes (needed for TKE qGPU, where an idle Pod still holds its GPU)")
		injectUUID  = flag.Bool("inject-gpu-uuid-annotation", true, "For single-Pod GPU PodSets, write annotation nvidia.com/use-gpuuuid with the physically free GPU UUIDs (for HAMi) into podSetUpdates")
	)
	flag.Parse()
	grs, gerr := parseGPUResources(*gpuRes)
	if gerr != nil {
		log.Fatalf("invalid --gpu-resources: %v", gerr)
	}
	gpuResources = grs

	cfg := Config{
		CheckName:          *checkName,
		NodeLabelKey:       *labelKey,
		FreeFBMiB:          *freeFB,
		ReservationGrace:   *grace,
		MaxMetricAge:       *maxAge,
		ManagedQueues:      map[string]bool{},
		InjectGPUUUID:      *injectUUID,
		CapByK8sAllocation: *capK8s,
	}
	for _, q := range strings.Split(*queues, ",") {
		if q = strings.TrimSpace(q); q != "" {
			cfg.ManagedQueues[q] = true
		}
	}

	var rc *rest.Config
	var err error
	if *kubeconfig != "" {
		rc, err = clientcmd.BuildConfigFromFlags("", *kubeconfig)
	} else {
		rc, err = rest.InClusterConfig()
		if err != nil && os.Getenv("KUBECONFIG") != "" {
			rc, err = clientcmd.BuildConfigFromFlags("", os.Getenv("KUBECONFIG"))
		}
	}
	if gerr != nil {
		log.Fatalf("build kube config: %v", err)
	}
	rc.UserAgent = "kueue-gpu-admission-check"
	dyn, err := dynamic.NewForConfig(rc)
	if gerr != nil {
		log.Fatalf("dynamic client: %v", err)
	}
	kube, err := kubernetes.NewForConfig(rc)
	if gerr != nil {
		log.Fatalf("kube client: %v", err)
	}

	c := &Controller{cfg: cfg, controllerName: *ctrlName, namespace: *namespace, dyn: dyn, kube: kube, prom: NewPromClient(*promURL, *promQuery, *promTimeout)}

	var lastOK atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		last := lastOK.Load()
		if last == 0 || time.Since(time.Unix(last, 0)) > 5**interval+30*time.Second {
			http.Error(w, "no successful reconcile recently", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	srv := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("health server: %v", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	log.Printf("starting kueue-gpu-admission-check check=%s namespace=%q prometheus=%s freeFB=%.2fMiB interval=%s injectGPUUUID=%v gpuResources=%s capByK8sAllocation=%v nodeLabelKey=%s", *checkName, *namespace, *promURL, *freeFB, *interval, *injectUUID, *gpuRes, *capK8s, *labelKey)

	run := func() {
		rctx, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		st := c.RunOnce(rctx)
		if st.listErr == nil {
			lastOK.Store(time.Now().Unix())
		}
	}
	run()
	t := time.NewTicker(*interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = srv.Shutdown(sctx)
			cancel()
			log.Printf("stopped")
			return
		case <-t.C:
			run()
		}
	}
}
