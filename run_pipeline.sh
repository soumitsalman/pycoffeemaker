#!/bin/bash
set -euo pipefail

if [[ -n "${BASH_SOURCE[0]:-}" && -f "${BASH_SOURCE[0]}" ]]; then
    WORKING_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
else
    WORKING_DIR="$(pwd -P)"
fi

if [[ -x "$WORKING_DIR/.venv/bin/python" ]]; then
    PYTHON="$WORKING_DIR/.venv/bin/python"
else
    PYTHON="$(command -v python3 || command -v python)"
fi
RUN="$WORKING_DIR/run.py"

set -a
# Pipeline defaults (override via .env)
PG_TIMEOUT=180
COLLECTOR_TIMEOUT=120

# BATCH SIZE vs CONTEXT_LEN
# Tesla T4: 16GB VRAM
# embedder: ctx_len=4096, batch_size=96
# extractor: ctx_len=3072, batch_size=15
# A100: 80GB VRAM
# embedder: ctx_len=4096, batch_size=256
# extractor: ctx_len=3072, batch_size=64
# digestor: ctx_len=16384, batch_size=384
# consolidator: ctx_len=16384, batch_size=256

TORCH_CUDA_ALLOC_CONF=expandable_segments:True
EMBEDDER_PATH=codefuse-ai/F2LLM-v2-80M
EMBEDDER_CONTEXT_LEN=4096
VECTOR_LEN=320

EXTRACTOR_PATH=fastino/gliner2.5-multi-v1
EXTRACTOR_CONTEXT_LEN=3072
EXTRACTOR_THRESHOLD=0.777

CLUSTER_EPS=0.472

VLLM_ENABLE_V1_MULTIPROCESSING=0

# Qwen3.5-4B
# Thinking mode for general tasks: temperature=1.0, top_p=0.95, top_k=20, min_p=0.0, presence_penalty=1.5, repetition_penalty=1.0
# Thinking mode for precise coding tasks (e.g. WebDev): temperature=0.6, top_p=0.95, top_k=20, min_p=0.0, presence_penalty=0.0, repetition_penalty=1.0
# Instruct (or non-thinking) mode for general tasks: temperature=0.7, top_p=0.8, top_k=20, min_p=0.0, presence_penalty=1.5, repetition_penalty=1.0
# Instruct (or non-thinking) mode for reasoning tasks: temperature=1.0, top_p=0.95, top_k=20, min_p=0.0, presence_penalty=1.5, repetition_penalty=1.0
# DIGESTOR_TOP_K=20
# DIGESTOR_REPETITION_PENALTY=1.0
# DIGESTOR_PRESENCE_PENALTY=0.0
# CONSOLIDATOR_TOP_K=20
# CONSOLIDATOR_REPETITION_PENALTY=1.0

# nvidia/NVIDIA-Nemotron-3-Nano-4B-BF16
# DIGESTOR_PATH=vllm://nvidia/NVIDIA-Nemotron-3-Nano-4B-BF16
# DIGESTOR_CONTEXT_LEN=8192
# DIGESTOR_TEMPERATURE=0.25
# DIGESTOR_TOP_P=0.95
# DIGESTOR_REPETITION_PENALTY=1.25

DIGESTOR_PATH=vllm://nvidia/NVIDIA-Nemotron-3-Nano-4B-BF16
DIGESTOR_CONTEXT_LEN=16384
DIGESTOR_TEMPERATURE=0.2
DIGESTOR_TOP_P=0.95
# DIGESTOR_TOP_K=50
DIGESTOR_REPETITION_PENALTY=1.2


CONSOLIDATOR_PATH=vllm://nvidia/NVIDIA-Nemotron-3-Nano-4B-BF16
CONSOLIDATOR_CONTEXT_LEN=16384
CONSOLIDATOR_TEMPERATURE=0.8
CONSOLIDATOR_TOP_P=0.95
CONSOLIDATOR_REPETITION_PENALTY=1.2
CONSOLIDATION_EPS=0.665
CONSOLIDATION_MAX_SIZE=48

BACKUP_BUCKET="${BACKUP_BUCKET:-s3://cafecito-archives-new/processingcache}"

# shellcheck disable=SC1091
[[ -f "$WORKING_DIR/.env" ]] && source "$WORKING_DIR/.env"
set +a

S5CMD_BIN="${S5CMD_BIN:-$HOME/go/bin/s5cmd}"
S3_ENDPOINT="${S3_ENDPOINT:-https://t3.storage.dev}"
export AWS_ACCESS_KEY_ID="${S3_ACCESS_KEY_ID:-}"
export AWS_SECRET_ACCESS_KEY="${S3_SECRET_ACCESS_KEY:-}"
export AWS_DEFAULT_REGION="${S3_REGION:-auto}"

RUN_COLLECTOR=0
RUN_EMBEDDER=0
RUN_EXTRACTOR=0
RUN_CLUSTERING=0
RUN_DIGESTOR=0
RUN_CONSOLIDATOR=0
RUN_PORTER=0

COLLECTOR_BATCH_SIZE=128
EMBEDDER_BATCH_SIZE=128
EXTRACTOR_BATCH_SIZE=24
CLUSTERING_BATCH_SIZE=128
DIGESTOR_BATCH_SIZE=32
CONSOLIDATOR_BATCH_SIZE=32
PORTER_BATCH_SIZE=32

usage() {
    cat >&2 <<'EOF'
Usage: run_pipeline.sh [STAGE BATCH_SIZE]...

Each flag enables a stage and sets its batch size:
  --collector N
  --embedder N
  --extractor N
  --clustering N
  --digestor N
  --consolidator N
  --porter N
EOF
    exit 2
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --collector)
            RUN_COLLECTOR=1
            COLLECTOR_BATCH_SIZE="${2:?--collector requires batch_size}"
            shift 2
            ;;
        --embedder)
            RUN_EMBEDDER=1
            EMBEDDER_BATCH_SIZE="${2:?--embedder requires batch_size}"
            shift 2
            ;;
        --extractor)
            RUN_EXTRACTOR=1
            EXTRACTOR_BATCH_SIZE="${2:?--extractor requires batch_size}"
            shift 2
            ;;
        --clustering)
            RUN_CLUSTERING=1
            CLUSTERING_BATCH_SIZE="${2:?--clustering requires batch_size}"
            shift 2
            ;;
        --digestor)
            RUN_DIGESTOR=1
            DIGESTOR_BATCH_SIZE="${2:?--digestor requires batch_size}"
            shift 2
            ;;
        --consolidator)
            RUN_CONSOLIDATOR=1
            CONSOLIDATOR_BATCH_SIZE="${2:?--consolidator requires batch_size}"
            shift 2
            ;;
        --porter)
            RUN_PORTER=1
            PORTER_BATCH_SIZE="${2:?--porter requires batch_size}"
            shift 2
            ;;
        -h|--help)
            usage
            ;;
        *)
            echo "Unknown argument: $1" >&2
            usage
            ;;
    esac
done

run_collector() {
    $PYTHON "$RUN" --mode COLLECTOR --batch_size "$COLLECTOR_BATCH_SIZE"
}

run_embedder() {
    $PYTHON "$RUN" --mode EMBEDDER --batch_size "$EMBEDDER_BATCH_SIZE"
}

run_extractor() {
    $PYTHON "$RUN" --mode EXTRACTOR --batch_size "$EXTRACTOR_BATCH_SIZE"
}

run_clustering() {
    local clscache_path="$WORKING_DIR/.cache/clscache"

    restore_clscache
    CLASSIFICATION_CACHE="$clscache_path" $PYTHON "$RUN" --mode CLUSTERING --batch_size "$CLUSTERING_BATCH_SIZE"
    backup_clscache
    rm -rf "$clscache_path"
}

run_digestor() {
    $PYTHON "$RUN" --mode DIGESTOR --batch_size "$DIGESTOR_BATCH_SIZE"
}

run_consolidator() {
    $PYTHON "$RUN" --mode CONSOLIDATOR --batch_size "$CONSOLIDATOR_BATCH_SIZE"
}

run_porter() {
    $PYTHON "$RUN" --mode PORTER --batch_size "$PORTER_BATCH_SIZE"
}

backup_clscache() {
    require_s3_clscache

    local clscache_root="$WORKING_DIR/.cache"
    local clscache_name="clscache"
    local dump_file="$clscache_root/clscache.tar.gz"
    local s3_key="clscache-${VECTOR_LEN}.tar.gz"

    echo "=== [STARTING] ZVEC Classification Cache Backup ==="
    tar -czf "$dump_file" -C "$clscache_root" "$clscache_name"
    "$S5CMD_BIN" --endpoint-url "$S3_ENDPOINT" cp \
        "$dump_file" "$BACKUP_BUCKET/$s3_key"
    rm -f "$dump_file"
    echo "=== [FINISHED] ZVEC Classification Cache Backup ==="
}

restore_clscache() {
    require_s3_clscache

    local clscache_root="$WORKING_DIR/.cache"
    local dump_file="$clscache_root/clscache.tar.gz"
    local s3_key="clscache-${VECTOR_LEN}.tar.gz"

    echo "=== [STARTING] ZVEC Classification Cache Restore ==="
    mkdir -p "$clscache_root"
    "$S5CMD_BIN" --endpoint-url "$S3_ENDPOINT" cp \
        "$BACKUP_BUCKET/$s3_key" "$dump_file"
    tar -xzf "$dump_file" -C "$clscache_root"
    rm -f "$dump_file"
    echo "=== [FINISHED] ZVEC Classification Cache Restore ==="
}

require_s3_clscache() {
    if [[ -z "${S3_ACCESS_KEY_ID:-}" ]]; then
        echo "Error: S3_ACCESS_KEY_ID is required for clscache backup/restore" >&2
        return 1
    fi
    if [[ -z "${S3_SECRET_ACCESS_KEY:-}" ]]; then
        echo "Error: S3_SECRET_ACCESS_KEY is required for clscache backup/restore" >&2
        return 1
    fi
    if [[ ! -x "$S5CMD_BIN" ]]; then
        echo "Error: s5cmd not found or not executable at $S5CMD_BIN" >&2
        return 1
    fi
}

COLLECTOR_PID=""
PORTER_PID=""
CLUSTERING_PID=""
PIPELINE_STATUS=0

shutdown_default() {
    [[ -n "${COMPLETION_WEBHOOK_URL:-}" ]] || return 0

    local -a curl_args=(-fsS -X POST)
    if [[ -n "${COMPLETION_WEBHOOK_API_KEY:-}" ]]; then
        local api_key_id="${COMPLETION_WEBHOOK_API_KEY%%:*}"
        local api_key_value="${COMPLETION_WEBHOOK_API_KEY#*:}"
        curl_args+=(-H "${api_key_id}: ${api_key_value}")
    fi
    curl "${curl_args[@]}" "$COMPLETION_WEBHOOK_URL" || true
}

shutdown_thundercompute() {
    if [[ -z "${THUNDERCOMPUTE_INSTANCE_ID:-}" || -z "${THUNDERCOMPUTE_API_KEY:-}" ]]; then
        echo "Warning: ThunderCompute deletion skipped: THUNDERCOMPUTE_INSTANCE_ID and THUNDERCOMPUTE_API_KEY are required" >&2
        return 0
    fi

    echo "Deleting ThunderCompute instance: $THUNDERCOMPUTE_INSTANCE_ID"
    curl -fsS --connect-timeout 10 --max-time 30 \
        -X POST \
        -H "Authorization: Bearer ${THUNDERCOMPUTE_API_KEY}" \
        -H "Content-Type: application/json" \
        -d '{}' \
        "https://api.thundercompute.com:8443/v1/instances/${THUNDERCOMPUTE_INSTANCE_ID}/delete" \
        || echo "Warning: ThunderCompute deletion failed" >&2
}

shutdown_runpod() {
    if [[ -z "${RUNPOD_POD_ID:-}" || -z "${RUNPOD_API_KEY:-}" ]]; then
        echo "Warning: Runpod deletion skipped: RUNPOD_POD_ID and RUNPOD_API_KEY are required" >&2
        return 0
    fi

    echo "Deleting Runpod pod: $RUNPOD_POD_ID"
    curl -fsS --connect-timeout 10 --max-time 30 \
        -X DELETE \
        -H "Authorization: Bearer ${RUNPOD_API_KEY}" \
        "https://api.runpod.io/v2/pods/${RUNPOD_POD_ID}" \
        || echo "Warning: Runpod deletion failed" >&2
}

shutdown() {
    local trap_status=$?
    local status=$PIPELINE_STATUS
    [[ $status -eq 0 && $trap_status -ne 0 ]] && status=$trap_status
    echo "=== [FINISHED PIPELINE] status=$status ==="

    case "${SHUTDOWN_PROVIDER:-default}" in
        runpod)         shutdown_runpod ;;
        thundercompute) shutdown_thundercompute ;;
        *)              shutdown_default ;;
    esac
}
trap shutdown EXIT

echo "=== [STARTING PIPELINE] ==="

if [[ $RUN_COLLECTOR -eq 1 ]]; then
    run_collector &
    COLLECTOR_PID=$!
fi

if [[ $RUN_EMBEDDER -eq 1 ]]; then
    run_embedder || PIPELINE_STATUS=$?
fi

if [[ $RUN_CLUSTERING -eq 1 ]]; then
    run_clustering &
    CLUSTERING_PID=$!
fi

if [[ $RUN_EXTRACTOR -eq 1 ]]; then
    run_extractor || PIPELINE_STATUS=$?
fi

if [[ $RUN_DIGESTOR -eq 1 ]]; then
    run_digestor || PIPELINE_STATUS=$?
fi

if [[ -n "$CLUSTERING_PID" ]]; then
    wait "$CLUSTERING_PID" || PIPELINE_STATUS=$?
fi

if [[ $RUN_CONSOLIDATOR -eq 1 ]]; then
    run_consolidator || PIPELINE_STATUS=$?
fi

if [[ $RUN_PORTER -eq 1 ]]; then
    run_porter &
    PORTER_PID=$!
fi

if [[ -n "$COLLECTOR_PID" ]]; then
    wait "$COLLECTOR_PID" || PIPELINE_STATUS=$?
fi
if [[ -n "$PORTER_PID" ]]; then
    wait "$PORTER_PID" || PIPELINE_STATUS=$?
fi

exit "$PIPELINE_STATUS"
