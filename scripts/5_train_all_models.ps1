Write-Host "=============================================" -ForegroundColor Cyan
Write-Host "   TRAIN ALL AVAILABLE ML MODELS             " -ForegroundColor Cyan
Write-Host "=============================================" -ForegroundColor Cyan

Write-Host "`n[1/2] Training all available models in Jupyter container..." -ForegroundColor Cyan
docker exec -u root dll-jupyter python /home/jovyan/work/src/ai_model/train_model.py --model all

Write-Host "`n[2/2] Creating model comparison artifacts..." -ForegroundColor Cyan
docker exec -u root dll-jupyter python /home/jovyan/work/src/ai_model/compare_models.py

Write-Host "`nDone. Check:" -ForegroundColor Green
Write-Host "  data/models/model_runs.jsonl"
Write-Host "  data/models/model_comparison.csv"
Write-Host "  data/models/latest_model_summary.json"

