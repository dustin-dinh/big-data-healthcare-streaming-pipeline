Write-Host "=============================================" -ForegroundColor Cyan
Write-Host "   COLLECT PIPELINE BENCHMARK SNAPSHOT       " -ForegroundColor Cyan
Write-Host "=============================================" -ForegroundColor Cyan

Write-Host "`nThis script records latency evidence from existing Bronze/Silver/Gold outputs." -ForegroundColor Yellow
Write-Host "Run it after Start Demo has produced Gold data for the clearest result.`n" -ForegroundColor Yellow

docker exec -u root dll-jupyter python /home/jovyan/work/src/benchmark/run_benchmark.py --scenario-name artifact_snapshot

Write-Host "`nBenchmark output:" -ForegroundColor Green
Write-Host "  data/runs/benchmark_results.csv"

