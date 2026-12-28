# Независимый расчёт метрик

Встроенная сводка доступна через NetworkSimulator.snapshot_metrics(). Модуль
analysis.calculate_metrics восстанавливает те же шесть значений по журналу одного
прогона без доступа к объектам симулятора. Нужен Python 3.13+ без дополнительных пакетов.

## Проверка из корня проекта

```bash
python -m anpa.demo --topology chain --trace chain.csv > chain.json
python -m analysis.calculate_metrics chain.csv --check chain.json
python -m anpa.demo --topology cycle --seed 2597 --log-format jsonl --log-file cycle.jsonl > cycle.json
python -m analysis.calculate_metrics cycle.jsonl --check cycle.json
python -m unittest discover -s tests -v
```

Команды создают локальные файлы. Сводки JSON и журналы в коммит не включаются.
Без --check выводится только расчёт. При сверке код выхода 0 означает совпадение,
1 означает расхождение, 2 указывает на ошибку чтения или формата.

| Поле | Правило |
|---|---|
| generated_data | Число уникальных packet_id в событиях GENERATE для DATA |
| delivered_data | Число уникальных DATA с событием DELIVER |
| pdr_pct | 100 × delivered_data / generated_data. Если DATA не создавались, возвращается null |
| mean_delay_s | Среднее время от GENERATE до первого DELIVER по доставленным DATA. Разность time_tick переводится из микросекунд в секунды. Без доставок возвращается null |
| overhead_packets | Количество уникальных tx_id в TX_START для всех типов, кроме DATA |
| overhead_bytes | Сумма size_bytes по этим передачам, включая ретрансляции и передачи с последующей потерей |

Повторная запись одного TX_START учитывается один раз. Приём у нескольких соседей
не увеличивает объём трафика. Для chain при seed 2597 ожидается доставка одного DATA
из одного, PDR 100 %, задержка 3,080001 с и четыре служебные передачи по 36 байт.

Используйте полный CSV или JSONL уровня info либо debug с начала одного запуска.
Границу задаёт сам симулятор через --until-tick включительно. У записей нет run_id,
поэтому журналы разных запусков нельзя склеивать. Проверка не выявляет все виды
неполноты журнала. Например, отсутствие последних событий может быть незаметно
без сверки со сводкой. Для пустого JSONL результат соответствует нулю событий.
