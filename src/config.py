from pydantic import BaseModel
import os






class Config(BaseModel):
    lakefs_access_key: str
    lakefs_secret_key: str
    lakefs_url: str
    lakefs_public_url: str
    shared_data_dir: str
    local_data_dir: str
    k8s_namespace: str
    shared_pvc_name: str
    local_pvc_name: str
    hdt_upload_callback_url: str
    neo4j_upload_callback_url: str
    spider_ip: str
    spider_port: int
    frink_address: str
    slack_token: str
    slack_channel: str
    email_address: str
    email_password: str
    smtp_port: int
    smtp_server: str
    gh_token: str
    kg_config_url: str
    # Suppress outgoing mail. A bool, deliberately: as a raw string, the
    # perfectly reasonable STOP_EMAIL="false" is truthy and silently keeps
    # every notification switched off.
    stop_email: bool
    temporal_host: str
    temporal_namespace: str
    networking_mode: str
    # Route SPARQL traffic through the frink-throttle nginx proxy (helm-charts repo).
    throttle_enabled: bool
    throttle_service: str
    throttle_port: int
    void_repo: str
    qlever_storage_class: str
    qlever_use_private_pvc: bool
    conversion_skip_repos: list[str]
    ldf_pvc_name: str
    ldf_pvc_size: str
    ldf_pvc_storage_class: str
    ldf_replicas: int
    ldf_image: str
    ldf_extra_datasources: list[dict]
    ldf_sync_image: str
    ldf_host_name: str
    qlever_image: str
    # Image for the per-KG QLever servers. Separate from qlever_image, which is
    # the INDEXER (and the federated server): an index built by one qlever build
    # is only readable by a server whose index format matches, so the two move
    # independently and deliberately.
    qlever_server_image: str
    qlever_indexer_cpu: str
    qlever_indexer_memory: str
    qlever_indexer_stxxl_memory: str
    qlever_index_pvc_size: str
    qlever_index_pvc_storage_class: str
    qlever_source_path: str
    qlever_state_configmap: str
    qlever_index_pvc_prefix: str
    qlever_index_previous_ttl_hours: int
    qlever_download_concurrency: int
    qlever_num_triples_per_batch: int
    qlever_federation_cpu: str
    qlever_federation_memory: str
    qlever_federation_cache_pct: float
    # qlever's -m (total memory for query processing), separate from -c (the
    # result cache, sized by cache_pct). Clamped to the pod's memory limit at
    # use, so lowering qlever_federation_memory cannot hand qlever a budget
    # bigger than the cgroup and turn a slow query into an OOMKill.
    qlever_federation_mem_max: str
    qlever_federation_index_basename: str
    qlever_federation_prefix: str
    qlever_federation_extra_args: list[str]
    # Whether a finished index build kicks the federation server rollover.
    # False on a build-only cluster that has nowhere to serve it from.
    qlever_federation_rollover_enabled: bool
    qlever_index_schedule_enabled: bool
    qlever_index_schedule_id: str
    qlever_index_schedule_cron: str
    qlever_index_schedule_timezone: str
    # Conversion memory derivation, applied when a webhook states only the pod
    # size. Both consumers get a fraction of the pod because both flags are
    # SOFT budgets for internal buffers, not caps on RSS.
    hdtc_memory_fraction: float
    stxxl_memory_fraction: float
    # Shared secret required on every webhook request (X-KACE-Token).
    webhook_token: str
    # Serve every endpoint under this path prefix (e.g. "/kace"). Empty = root.
    webhook_path_prefix: str
    # Remote (GKE) cluster access. Empty = single-cluster mode, everything local.
    remote_kubeconfig: str
    remote_kube_context: str
    remote_namespace: str
    # Bucket used to ship the finished federated index from the build cluster
    # to the serving cluster (GCS via its S3-compatible endpoint).
    qlever_index_bucket: str
    qlever_index_bucket_endpoint: str
    qlever_index_bucket_access_key: str
    qlever_index_bucket_secret_key: str
    # Storage class for the SERVING index PVC on the remote cluster;
    # qlever_index_pvc_storage_class is the build cluster's.
    qlever_index_serving_storage_class: str
    # Size of the SERVING index PVC. Empty = same as the build PVC. They differ
    # because the build volume needs room for intermediates while the serving
    # volume only holds the finished index -- and on the serving side that is
    # premium SSD billed by the provisioned TiB, not by what is used.
    qlever_index_serving_pvc_size: str
    # kgf-rs bundle flow (/convert_kgf, /handle_tag_creation_kgf). KACE writes
    # the bucket with its own HMAC key: the server's kgf-bundles-reader key is
    # read-only, and the qlever index bucket key is not reused.
    kgf_image: str
    kgf_bucket: str
    kgf_bucket_endpoint: str
    kgf_bucket_access_key: str
    kgf_bucket_secret_key: str
    kgf_prefixes_url: str
    kgf_deployment: str
    kgf_public_url: str
    # Where owner failure issues are opened ("org/repo"); needs gh_token. Same
    # repo the RIOT validation Job files its issues in.
    owner_issue_repo: str



config = Config(
    lakefs_access_key=os.environ.get('LAKEFS_ACCESS_KEY',''),
    lakefs_secret_key=os.environ.get('LAKEFS_SECRET_KEY',''),
    lakefs_public_url = os.environ.get('LAKEFS_PUBLIC_URL',''),
    lakefs_url=os.environ.get('LAKEFS_URL','https://frink-lakefs.apps.renci.org'),
    shared_data_dir=os.environ.get('SHARED_DATA_DIR',''),
    local_data_dir=os.environ.get('LOCAL_DATA_DIR',f'{os.path.dirname(__file__)}/../data'),
    k8s_namespace=os.environ.get('K8S_NAMESPACE', ''),
    shared_pvc_name=os.environ.get('SHARED_PVC_NAME', ''),
    local_pvc_name=os.environ.get('LOCAL_PVC_NAME', ''),
    hdt_upload_callback_url=os.environ.get('HDT_UPLOAD_CALLBACK_URL', 'http://localhost:9898/upload_hdt_callback'),
    neo4j_upload_callback_url=os.environ.get('NEO4J_UPLOAD_CALLBACK_URL', 'http://localhost:9898/upload_neo4j_files'),
    slack_webhook_url=os.environ.get('SLACK_URL', ''),
    spider_ip=os.environ.get('SPIDER_IP', ''),
    spider_port=int(os.environ.get('SPIDER_PORT', 9090)),
    frink_address=os.environ.get('FRINK_ADDRESS', 'https://frink.apps.renci.org'),
    slack_token=os.environ.get('SLACK_TOKEN', ''),
    slack_channel=os.environ.get('SLACK_CHANNEL', ''),
    email_address=os.environ.get('EMAIL_ADDRESS', ''),
    email_password=os.environ.get('EMAIL_PASSWORD', ''),
    smtp_server=os.environ.get('SMTP_SERVER', ''),
    smtp_port=int(os.environ.get('SMTP_PORT', 25)),
    gh_token=os.environ.get('GH_TOKEN', ''),
    kg_config_url=os.environ.get('KG_CONFIG_URL', 'https://raw.githubusercontent.com/frink-okn/okn-registry/refs/heads/main/docs/registry/kgs.yaml'),
    stop_email=os.environ.get('STOP_EMAIL', '').strip().lower() in ('1', 'true', 'yes', 'on'),
    temporal_host=os.environ.get('TEMPORAL_HOST', 'localhost:7233'),
    temporal_namespace=os.environ.get('TEMPORAL_NAMESPACE', 'default'),
    networking_mode=os.environ.get('NETWORKING_MODE', 'ingress'),
    throttle_enabled=os.environ.get('THROTTLE_ENABLED', 'false').lower() == 'true',
    throttle_service=os.environ.get('THROTTLE_SERVICE', 'frink-throttle'),
    throttle_port=int(os.environ.get('THROTTLE_PORT', '8080')),
    void_repo=os.environ.get('VOID_REPO', 'okn-void:develop'),
    qlever_storage_class=os.environ.get('QLEVER_STORAGE_CLASS', ''),
    qlever_use_private_pvc=os.environ.get('QLEVER_USE_PRIVATE_PVC', 'true').lower() == 'true',
    conversion_skip_repos=[r.strip() for r in os.environ.get('CONVERSION_SKIP_REPOS', '').split(',') if r.strip()],
    ldf_pvc_name=os.environ.get('LDF_PVC_NAME', 'frink-ldf-data'),
    ldf_pvc_size=os.environ.get('LDF_PVC_SIZE', '500Gi'),
    ldf_pvc_storage_class=os.environ.get('LDF_PVC_STORAGE_CLASS', ''),
    ldf_replicas=int(os.environ.get('LDF_REPLICAS', '2')),
    ldf_image=os.environ.get('LDF_IMAGE', 'containers.renci.org/frink/ldf-server:2023-09-13'),
    ldf_extra_datasources=__import__('json').loads(os.environ.get('LDF_EXTRA_DATASOURCES', '[]')),
    ldf_sync_image=os.environ.get('LDF_SYNC_IMAGE', ''),
    ldf_host_name=os.environ.get('LDF_HOST_NAME', 'frink.apps.renci.org'),
    qlever_image=os.environ.get('QLEVER_IMAGE', 'adfreiburg/qlever:commit-99b6db5'),
    qlever_server_image=os.environ.get('QLEVER_SERVER_IMAGE', 'adfreiburg/qlever:commit-70c9f855d0'),
    qlever_indexer_cpu=os.environ.get('QLEVER_INDEXER_CPU', '8'),
    qlever_indexer_memory=os.environ.get('QLEVER_INDEXER_MEMORY', '100Gi'),
    qlever_indexer_stxxl_memory=os.environ.get('QLEVER_INDEXER_STXXL_MEMORY', '40G'),
    qlever_index_pvc_size=os.environ.get('QLEVER_INDEX_PVC_SIZE', '3Ti'),
    qlever_index_pvc_storage_class=os.environ.get('QLEVER_INDEX_PVC_STORAGE_CLASS', 'premium-rwo'),
    qlever_source_path=os.environ.get('QLEVER_SOURCE_PATH', '/shared/qlever-source'),
    qlever_state_configmap=os.environ.get('QLEVER_STATE_CONFIGMAP', 'kace-qlever-state'),
    qlever_index_pvc_prefix=os.environ.get('QLEVER_INDEX_PVC_PREFIX', 'kace-qlever-index-'),
    qlever_index_previous_ttl_hours=int(os.environ.get('QLEVER_INDEX_PREVIOUS_TTL_HOURS', '24')),
    qlever_download_concurrency=int(os.environ.get('QLEVER_DOWNLOAD_CONCURRENCY', '4')),
    qlever_num_triples_per_batch=int(os.environ.get('QLEVER_NUM_TRIPLES_PER_BATCH', '5000000')),
    qlever_federation_cpu=os.environ.get('QLEVER_FEDERATION_CPU', '8'),
    qlever_federation_memory=os.environ.get('QLEVER_FEDERATION_MEMORY', '200Gi'),
    qlever_federation_cache_pct=float(os.environ.get('QLEVER_FEDERATION_CACHE_PCT', '0.70')),
    qlever_federation_mem_max=os.environ.get('QLEVER_FEDERATION_MEM_MAX', '30720M'),
    qlever_federation_index_basename=os.environ.get('QLEVER_FEDERATION_INDEX_BASENAME', 'frink'),
    qlever_federation_prefix=os.environ.get('QLEVER_FEDERATION_PREFIX', 'federation'),
    qlever_federation_extra_args=[a.strip() for a in os.environ.get('QLEVER_FEDERATION_EXTRA_ARGS', '').split(',') if a.strip()],
    qlever_federation_rollover_enabled=os.environ.get('QLEVER_FEDERATION_ROLLOVER_ENABLED', 'true').lower() == 'true',
    qlever_index_schedule_enabled=os.environ.get('QLEVER_INDEX_SCHEDULE_ENABLED', 'true').lower() == 'true',
    qlever_index_schedule_id=os.environ.get('QLEVER_INDEX_SCHEDULE_ID', 'qlever-index-weekly'),
    # Default: Friday 18:00 (after 5PM) — multi-day build (~1d17h) finishes well before Sunday night.
    qlever_index_schedule_cron=os.environ.get('QLEVER_INDEX_SCHEDULE_CRON', '0 18 * * 5'),
    qlever_index_schedule_timezone=os.environ.get('QLEVER_INDEX_SCHEDULE_TIMEZONE', 'UTC'),
    hdtc_memory_fraction=float(os.environ.get('HDTC_MEMORY_FRACTION', '0.75')),
    stxxl_memory_fraction=float(os.environ.get('STXXL_MEMORY_FRACTION', '0.5')),
    webhook_token=os.environ.get('WEBHOOK_TOKEN', ''),
    webhook_path_prefix=os.environ.get('WEBHOOK_PATH_PREFIX', '').rstrip('/'),
    remote_kubeconfig=os.environ.get('REMOTE_KUBECONFIG', ''),
    remote_kube_context=os.environ.get('REMOTE_KUBE_CONTEXT', ''),
    remote_namespace=os.environ.get('REMOTE_NAMESPACE', ''),
    qlever_index_bucket=os.environ.get('QLEVER_INDEX_BUCKET', ''),
    qlever_index_bucket_endpoint=os.environ.get('QLEVER_INDEX_BUCKET_ENDPOINT', 'https://storage.googleapis.com'),
    qlever_index_bucket_access_key=os.environ.get('QLEVER_INDEX_BUCKET_ACCESS_KEY', ''),
    qlever_index_bucket_secret_key=os.environ.get('QLEVER_INDEX_BUCKET_SECRET_KEY', ''),
    qlever_index_serving_storage_class=os.environ.get('QLEVER_INDEX_SERVING_STORAGE_CLASS', 'premium-rwo'),
    qlever_index_serving_pvc_size=os.environ.get('QLEVER_INDEX_SERVING_PVC_SIZE', ''),
    kgf_image=os.environ.get('KGF_IMAGE', 'ghcr.io/frink-okn/kgf:v0.6.0'),
    kgf_bucket=os.environ.get('KGF_BUCKET', 'frink-kgf-bundles'),
    kgf_bucket_endpoint=os.environ.get('KGF_BUCKET_ENDPOINT', 'https://storage.googleapis.com'),
    kgf_bucket_access_key=os.environ.get('KGF_BUCKET_ACCESS_KEY', ''),
    kgf_bucket_secret_key=os.environ.get('KGF_BUCKET_SECRET_KEY', ''),
    kgf_prefixes_url=os.environ.get('KGF_PREFIXES_URL', 'https://raw.githubusercontent.com/frink-okn/okn-registry/refs/heads/main/docs/registry/prefixes.yaml'),
    kgf_deployment=os.environ.get('KGF_DEPLOYMENT', 'frink-kgf-server'),
    kgf_public_url=os.environ.get('KGF_PUBLIC_URL', 'https://apps.okn.us/kgf'),
    owner_issue_repo=os.environ.get('OWNER_ISSUE_REPO', 'frink-okn/graph-coordination'),
)
