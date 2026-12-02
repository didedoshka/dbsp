# Название проекта

**Проектное задание:** DBSP/Feldera: инкрементальное выполнение запросов, [ссылка на задание](https://distsys.ru/osukhoroslov/nis2/src/branch/main/project-tasks/p21-dbsp-feldera.md)

**Участники:**

- Горохов Дмитрий
- Понкратов Александр

## Сокращённый запуск

Требования: Rust (edition 2024), Docker, Feldera `pipeline-manager` на `127.0.0.1:8080`.

Запустить Feldera в Docker в отдельном терминале:

```sh
docker run -p 8080:8080 images.feldera.com/feldera/pipeline-manager:0.375.0
```

Из каталога `dbsp/` выполнить проверку шести контрольных пакетов на трёх движках:

```sh
cargo run
```

Для КТ-2 собрать release-бинарник, воспроизвести сохранённый вход и измерить инкрементальный движок:

```sh
cargo build --release --locked
out=$(mktemp -d)
target/release/dbsp generate > "$out/pilot.jsonl"
cmp nis/cp2/pilot.jsonl "$out/pilot.jsonl"
target/release/dbsp check "$out/pilot.jsonl"
target/release/dbsp bench incremental "$out/pilot.jsonl" 1 3 > "$out/incremental.csv"
target/release/dbsp summary "$out/incremental.csv"
```

У `bench` последние два аргумента — число пакетов между чтениями и число повторов. Имена движков — `incremental`, `naive`, `feldera`. Вариант `feldera` выводит в stderr суммарное число ingress-запросов и опросов токенов за каждый временной прогон после начальной загрузки.

Две истории удалений с одинаковыми живыми строками проверяются в отдельных процессах:

```sh
for run in 1 2 3; do
    target/release/dbsp check history 0
    target/release/dbsp check history 16384
done
```

## Навигация

- [Описание проекта](nis/project.md)
- [План эксперимента](nis/experiment-plan.md)
- [Контрольная точка 1](nis/checkpoints/01.md)
- [Контрольная точка 2](nis/checkpoints/02.md)
- [Схема инкрементального соединения](nis/incremental-join.svg)
- Контрольная точка 3, состояние, результаты, финальная версия: ещё не созданы
- Код: [src/](src/)
- Запрос: [sql/01.sql](sql/01.sql)
- Тесты: [контрольные пакеты](nis/cp2/fixture.jsonl), [проверка удалений](nis/cp2/history.jsonl)
- Данные: [трасса и результаты КТ-2](nis/cp2/)
