#!/usr/bin/env bash
# Последовательно прогоняем пайплайн за несколько дат.
set -u

DATES=("$@")
if [[ ${#DATES[@]} -eq 0 ]]; then
    DATES=(2026-03-05 2026-03-06)
fi

FAILED=0
for LOAD_DATE in "${DATES[@]}"; do
    echo "=== Запуск за $LOAD_DATE ==="
    if [[ -f /home/student/study/store_hse/spark_check/run_check.sh ]] && command -v spark-submit >/dev/null; then
        bash /home/student/study/store_hse/spark_check/run_check.sh --load-date "$LOAD_DATE" --log-file checks.log
    else
        docker exec ubuntu-vm bash /home/student/study/store_hse/spark_check/run_check.sh --load-date "$LOAD_DATE" --log-file checks.log
    fi
    if [[ $? -ne 0 ]]; then
        FAILED=1
        echo "Ошибка при проверках за $LOAD_DATE"
    fi
done

exit "$FAILED"
