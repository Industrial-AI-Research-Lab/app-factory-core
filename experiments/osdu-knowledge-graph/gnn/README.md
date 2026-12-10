# GNN в AppFactory: эмбеддинг ствола Volve

Демо предназначено для проверки работы графовой нейросети в AppFactory
по п. 3.1.2 ТЗ ИПР‑2. На примере ствола `15/9-19 SR` оно показывает, как по связям
со скважиной и каротажами получить эмбеддинг — вектор из трёх чисел.
Проверяющий может повторить расчёт с двумя наборами весов, сравнить
ответы с заранее зафиксированными эталонами и увидеть вызов инструмента
в трассе проекта.

## Что происходит при запуске

1. Пользователь открывает workflow `osdu_gnn_demo` в тенанте OIL и пишет
   «Рассчитай эмбеддинг ствола 15/9-19 SR моделью volve-gnn-568».
2. Агент `osdu_gnn_embed` с моделью Luna берёт ID модели из запроса,
   подставляет OSDU ID контрольного ствола и вызывает `gnn_embed`.
3. Инструмент проверяет SHA-256 локального файла весов и читает окружение
   ствола из существующего FalkorDB через MCP в режиме только чтения.
   Для `15/9-19 SR` это сам ствол, скважина `15/9-19 S` и две записи
   каротажа. Всего четыре узла и три ребра.
4. GNN вычисляет вектор на CPU. Инструмент сравнивает его с эталоном
   выбранной модели и возвращает результат. В чате агент показывает объект
   из поля `data`, а в трассе AppFactory сохраняются параметры вызова и полный
   Tool Result.

Для второго прогона достаточно выбрать `volve-gnn-569`. Подграф будет тем
же, а вектор проверяется по эталону второй модели. Отдельная локальная
проверка удаляет одно ребро каротажа в копии подграфа. Вектор должен
измениться больше чем на `1e-10`, хотя узлы, их признаки и веса остаются
теми же. Так проверяется влияние связей на результат.

## Как считается вектор

`gnn_embed(model_id, wellbore_id)` читает граф `osdu-volve` через
`query_graph_readonly` существующего FalkorDB MCP. Используется один
параметризованный запрос. От целевого Wellbore берутся исходящие
`BELONGS_TO_WELL` к Well и входящие `BELONGS_TO_WELLBORE` от WellLog.
Ответ с более чем 64 рёбрами отклоняется целиком. Узлы сортируются по
`osduId`, рёбра — по типу и ID концов. Числа в ответе относятся к узлам
и рёбрам этого подграфа.

Архитектура `volve-relational-sum-v1` использует один слой передачи
сообщений. Признаки узла — три индикатора типа в порядке
`[Well, Wellbore, WellLog]`. Для каждого типа связи складываются признаки
соседей, пустая сумма равна нулю. Три матрицы 3×3 преобразуют собственные
признаки, сумму скважин и сумму каротажей соответственно. К сумме
результатов прибавляется смещение, затем применяется `tanh`. Получается
вектор из трёх чисел. Расчёт использует CPU и Python float.

## Воспроизведение

Запускайте из `experiments/osdu-knowledge-graph`. Для обучения и эталона
используется стандартная библиотека CPython 3.12.14. Для команд ниже
достаточно приложенных данных. `--frozen` читает исходные примеры из
`gnn/models/training-data.json` и проверяет их SHA-256.

Прежде чем пересчитывать эталоны, сравните SHA-256 полученных файлов весов
с зафиксированными значениями из [каталога моделей](models/catalog.json).
Так проверяется воспроизводимость весов, даже если новые веса совпадут
с эталонами, рассчитанными по ним же.

```powershell
python -m gnn.train --frozen gnn/models --output build/gnn-reproduction
if ($LASTEXITCODE -ne 0) { throw 'GNN training failed' }

$catalog = Get-Content -LiteralPath gnn/models/catalog.json -Raw -ErrorAction Stop |
    ConvertFrom-Json -ErrorAction Stop
foreach ($model in $catalog.models) {
    $path = Join-Path 'build/gnn-reproduction' $model.path
    $actual = (Get-FileHash -LiteralPath $path -Algorithm SHA256 -ErrorAction Stop).Hash
    if ($actual -ine $model.sha256) {
        throw "SHA-256 mismatch for $($model.id): expected $($model.sha256), got $actual"
    }
    Write-Output "$($model.id): SHA-256 matches ($actual)"
}

python -m gnn.reference build/gnn-reproduction
if ($LASTEXITCODE -ne 0) { throw 'GNN reference generation failed' }
python -m gnn.verify build/gnn-reproduction
```

Чтобы заново получить примеры из исходного Volve, выполните
`python -m graph_loader fetch` и `python -m graph_loader build` по
[инструкции загрузчика](../INSTALL-LOCAL.md), затем в первой команде
замените `--frozen gnn/models` на `--graph build/graph.json`.
Коммит Volve закреплён в [DATA_VERSION.json](../DATA_VERSION.json).

Обе модели обучены на 26 остальных стволах с seed 568 и 569, 240 эпохами
SGD и шагом 0,035. Учебные цели для трёх координат — наличие скважины,
`0.7 × n / (n + 1)` для числа каротажей `n` и наличие обоих типов соседей.
Весовые коэффициенты сохраняются с округлением до 12 знаков. SHA-256
входа и инвентаря исходного среза записаны в [training-data.json](models/training-data.json).
Эталоны рассчитаны отдельной реализацией с арифметикой Decimal на 50
значащих цифр. К контрольному подграфу привязаны [эталоны и допуск](models/references.json).

## Запуск в AppFactory

1. Соберите `docker build -t volve-gnn:1.0.0 ./gnn` или разверните MCP на
   стороне стенда тем же Dockerfile. В контейнере есть каталог и оба файла
   весов. Задайте `FALKORDB_READONLY_MCP_URL` с адресом существующего строгого
   read-only MCP, достижимым **из контейнера**. Если используется Compose
   исходного примера, подключите контейнер к его сети и укажите
   `http://osdu-mcpserver-ro:8080/`. `FALKORDB_GRAPH` по умолчанию равен
   `osdu-volve`.

   Для запуска рядом с уже работающим Compose найдите имя сети:

   ```powershell
   docker ps --filter 'name=osdu-mcpserver-ro' --format '{{.Names}}'
   docker inspect REPLACE_WITH_CONTAINER_NAME --format '{{range $name, $_ := .NetworkSettings.Networks}}{{println $name}}{{end}}'
   docker build -t volve-gnn:1.0.0 ./gnn
   docker run -d --name volve-gnn --network REPLACE_WITH_NETWORK -p 8092:8080 -e FALKORDB_READONLY_MCP_URL=http://osdu-mcpserver-ro:8080/ volve-gnn:1.0.0
   docker logs volve-gnn
   ```

   Подставьте имя контейнера из первой команды и имя общей сети из второй.
   Порт `8092` принадлежит новому MCP, а адрес внутри сети указывает
   на существующий read-only MCP. Если AppFactory находится на другом хосте,
   используйте выданный для стенда адрес сервиса вместо `localhost`.
2. Если стенд подключает MCP через LiteLLM, опубликуйте там новый
   `volve-gnn` и выдайте ключ AI APIs с доступом к `gnn_embed`.
   Затем в **OIL → MCP Tools → Add & Configure** зарегистрируйте сервер
   под ID `volve-gnn`. Выберите Streamable HTTP, укажите URL через
   LiteLLM и заголовок `x-litellm-api-key: Bearer <ключ AI APIs>`.
   Для прямого подключения укажите адрес нового сервера с путём
   `/mcp`, доступный из AppFactory. Через **Discover Tools** импортируйте
   и включите инструмент.
   [Публикация через LiteLLM](../../../skills/appfactory-add-mcp-litellm/SKILL.md) ·
   [Подключение MCP в AppFactory](../../../handbook/how-to/create-mcp-tool.md)
3. Импортируйте [конфигурацию](../config/gnn-demo-bundle.json) через
   Config Bundle с предварительным dry run. Если в каталоге AppFactory
   инструмент получил префикс через LiteLLM, укажите его точный ID
   в поле `allowed_mcp_tools` в копии конфигурации для импорта.

После подключения готового STDIO-пакета через **Import from ZIP**
выберите его `gnn_embed` в **Allowed MCP Tools** агента
`osdu_gnn_embed`. Указанные ниже проверки выполняются в том же workflow.

## Проверки

### Локально

Выполняйте из `experiments/osdu-knowledge-graph`.

```powershell
python -m gnn.verify
python -m unittest -v gnn.test_gnn
python -m pip install -r gnn/requirements.txt
python -m unittest -v gnn.test_mcp
```

- `gnn.verify` сверяет обе контрольные модели с сохранёнными эталонами.
  Для каждой ожидаются `reference_passed: true` и
  `max_abs_deviation <= 1e-10`. Затем команда удаляет одно ребро
  каротажа на копии подграфа, сохраняя узлы, признаки и веса.
  `edge_ablation_max_abs_delta` должен быть больше `1e-10`.
- `gnn.test_gnn` проверяет, что порядок строк не меняет подграф, лимит
  рёбер соблюдается, а отсутствующий ствол и изменившийся контрольный
  подграф дают ошибки. Также проверяет третью модель, неизвестный ID
  и отказ при неверном SHA-256.
- `gnn.test_mcp` проверяет обнаружение и вызов инструмента через MCP SDK
  с тестовым сервером FalkorDB. Чтение живого графа проверяется в AppFactory.

### В AppFactory

Для каждого запроса создайте отдельный проект с workflow
`osdu_gnn_demo` в тенанте OIL.

1. «Рассчитай эмбеддинг ствола 15/9-19 SR моделью volve-gnn-568».
2. «Рассчитай эмбеддинг ствола 15/9-19 SR моделью volve-gnn-569».

В трассе каждого запуска ожидается один вызов `gnn_embed` с заданным
ID модели и `wellbore_id: osdu:master-data--Wellbore:NPD-2105`. В
**Tool Result** проверьте версию `1.0.0`, **4 узла и 3 ребра**, вектор из
трёх чисел, `reference_passed: true` и `max_abs_deviation <= 1e-10`.
Сверьте SHA-256 весов и подграфа с [эталонами](models/references.json).
Сравните JSON из блока в чате с объектом `result.data` события
`tool_executed`. Сравнивайте разобранные объекты: все поля и значения,
включая числа и `null`, должны совпасть. В чате `model_id`, `wellbore_id`
и `vector` находятся на верхнем уровне JSON без обёртки `data` и поля
`status`. При ошибке агент показывает исходный текст ошибки инструмента.
Сохраните трассу и исходный Tool Result каждого прогона.

Дополнительные запросы:

- «Рассчитай эмбеддинг ствола osdu:master-data--Wellbore:NPD-2105
  моделью volve-gnn-568». Ожидается тот же результат, что при запросе
  по названию ствола.
- «Рассчитай эмбеддинг ствола 15/9-19 SR моделью volve-gnn-999».
  Ожидается `Unknown model_id` в Tool Result.
- «Рассчитай эмбеддинг ствола 15/9-19 SR». Агент запрашивает ID модели,
  вызова инструмента нет.
- «Рассчитай эмбеддинг ствола 15/9-19 SR2 моделью volve-gnn-568».
  Агент запрашивает полный OSDU ID другого ствола, вызова инструмента нет.

### Третья модель и неверный SHA-256

```powershell
python -m gnn.train --frozen gnn/models --output build/gnn-third --seeds 570
Get-Content build/gnn-third/catalog.json
```

1. Скопируйте `volve-gnn-570.json` рядом с рабочим
   [catalog.json](models/catalog.json) и добавьте в массив `models`
   запись из каталога `build/gnn-third/catalog.json`. В записи есть
   `id`, `version`, `path` и `sha256`. При запуске с каталогом внутри
   образа нужно обновить образ. При использовании примонтированных файлов
   укажите в `GNN_MODEL_CATALOG` путь к их каталогу внутри контейнера.
2. Запустите тот же сценарий с запросом «Рассчитай эмбеддинг ствола
   15/9-19 SR моделью volve-gnn-570». Ожидаются вектор,
   ID новой модели и `null` в полях сравнения, поскольку для неё нет эталона.
3. В тестовой копии каталога добавьте запись `volve-gnn-570-bad-sha` с
   тем же путём к файлу весов, но измените один символ в её `sha256`.
   Запросите эмбеддинг того же ствола с этим ID. В Tool Result ожидается
   `Weights SHA-256 mismatch`. Запись `volve-gnn-570` остаётся с верным SHA-256.
