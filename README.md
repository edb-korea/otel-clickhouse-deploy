# otel-clickhouse-deploy

여러 대의 RHEL 계열 서버에 **OpenTelemetry Collector(otelcol-contrib)** 를 자동으로 설치하고,
서버 메트릭과 systemd 저널 로그를 **로드밸런서 없이** 샤딩/복제된 ClickHouse 클러스터로 바로 적재하는 Ansible 코드입니다.

참고 문서: [ClickHouse + OpenTelemetry 서버 모니터링 구축 가이드](https://github.com/edb-korea/Clickhouse_Tip/blob/main/30-3.Example_OpenTelemetry%20%EC%84%9C%EB%B2%84%20%EB%AA%A8%EB%8B%88%ED%84%B0%EB%A7%81.md)
(1샤드 x 3레플리카 기준). 이 저장소는 그 가이드를 **N샤드 x M레플리카** 로 확장하고 전 과정을 자동화합니다.

## 1. 아키텍처

```
[수집 대상 서버들: otel_collectors]                 [ClickHouse 클러스터: clickhouse_nodes]
  otelcol-contrib                                    인스턴스마다 동일한 테이블
   ├─ hostmetrics (cpu/mem/disk/fs/net/...)            otel_logs, otel_metrics_*        <- Distributed
   ├─ journald    (systemd 저널)                         └─ rand() 로 샤드 선택
   └─ clickhouse exporter ── tcp://n1:9000,n2:9000,...      otel_logs_local, otel_metrics_*_local
        (LB 없음, collector별 시작 노드 + 장애 시 다음 노드)  <- ReplicatedMergeTree (샤드 내 복제)
```

- **LB 없음**: 각 collector의 DSN에 ClickHouse 인스턴스를 전부 나열하되, collector마다 목록을 **회전**시키고
  `connection_open_strategy=in_order` 를 씁니다.
  - collector i (전체 C대)는 인스턴스 `i*N/C` 번째부터 시작 → 적재 부하가 인스턴스에 고르게 분산
    (예: collector 3대, 인스턴스 6개 → 각각 node1:9000 / node2:9000 / node3:9000)
  - 시작 인스턴스가 응답하지 않으면 목록의 다음 인스턴스로 연결 (장애 조치 순서가 결정적)
  - `round_robin` 은 연결을 새로 열 때만 분산되고 커넥션 풀이 연결을 재사용하므로 실제로는 소수 인스턴스에
    몰립니다(검증 환경에서 6개 중 2개). 그래서 기본값을 회전 + `in_order` 로 했습니다 (`otel_ch_endpoint_rotate`).
- **샤딩 + 복제**: 클러스터가 2샤드 이상이면 (자동 감지)
  - `<table>_local`: `ReplicatedMergeTree` — 샤드 안의 레플리카끼리 Keeper로 복제
  - `<table>`: `Distributed(cluster, otel, <table>_local, rand())` — 모든 인스턴스에 존재
  - collector는 아무 인스턴스의 `<table>`(Distributed)에 INSERT → 행이 해당 샤드로 전달 → 샤드 내 레플리카로 복제
- 1샤드 클러스터면 가이드와 같이 `ReplicatedMergeTree` 테이블에 직접 적재합니다.
- 테이블 스키마는 고정 버전(otelcol-contrib **v0.166.0**)의 `clickhouseexporter` 공식 DDL과 동일하며,
  Collector는 `create_schema: false` 로 동작합니다 (DDL은 Ansible이 관리).

## 2. 구성 요소

| 파일 | 내용 |
|---|---|
| `site.yml` | 1) ClickHouse 스키마/계정 생성 (컨트롤러에서 HTTP로 실행) 2) collector 설치·설정·검증 |
| `uninstall.yml` | collector 제거, `-e otel_drop_schema=true` 이면 DB/계정까지 삭제 |
| `inventories/example/` | 예제 인벤토리: `hosts.yml` (수집 노드), `group_vars/all.yml` (ClickHouse 노드 등 변수) |
| `roles/otel_clickhouse_schema` | DB, 테이블(로그 + 메트릭 5종), 쓰기 전용 계정, 검증 |
| `roles/otel_collector` | RPM 설치, journald 영구 저장, 설정, systemd drop-in, 적재 검증 |

## 3. 사전 조건

- **Ansible 컨트롤러**: ansible-core 2.14+ (builtin 모듈만 사용, 추가 컬렉션 불필요).
  GitHub에서 RPM을 받을 수 있어야 합니다 (오프라인이면 4.4 참고).
- **수집 대상 서버**: RHEL / Rocky / Alma 8·9 (x86_64, aarch64), systemd, sudo 권한.
- **ClickHouse 클러스터**
  - `remote_servers` 에 클러스터 정의, 인스턴스마다 `{shard}` / `{replica}` 매크로, Keeper 동작
  - 2샤드 이상이면 클러스터에 `<secret>` 설정 (Distributed INSERT가 다른 샤드로 전달될 때 같은 사용자로 인증)
    또는 `remote_servers` 의 replica에 user/password 지정
  - DDL용 계정(`clickhouse_admin_user`)에 `access_management` (CREATE USER) 권한
- **네트워크**
  - 수집 서버 → ClickHouse 각 인스턴스의 native 포트 (9000, ring 구성이면 9001도)
  - Ansible 컨트롤러 → ClickHouse HTTP 포트 (8123, ring 구성이면 8124도)
  - collector는 아웃바운드만 사용하므로 수집 서버의 방화벽/SELinux 변경은 필요 없습니다.

## 4. 사용법

### 4.1 인벤토리 작성

`inventories/example` 을 복사해 환경별 인벤토리를 만듭니다. `inventories/` 아래의 example 외 디렉터리는
`.gitignore` 에 등록되어 있어 실제 주소/비밀번호가 커밋되지 않습니다.

```bash
cp -r inventories/example inventories/prod
```

**메트릭 수집 노드** — `inventories/prod/hosts.yml` 의 `otel_collectors` 그룹:

```yaml
otel_collectors:
  vars:
    ansible_user: ec2-user
  hosts:
    web-1: { ansible_host: 10.0.1.11 }
    web-2: { ansible_host: 10.0.1.12 }
    ch-ring-1: { ansible_host: 10.0.0.21 }   # ClickHouse 노드 자신도 수집 대상이 될 수 있음
```

**ClickHouse 노드** — `inventories/prod/group_vars/all.yml`:

```yaml
clickhouse_cluster_name: "ch_ring"          # SELECT DISTINCT cluster FROM system.clusters
clickhouse_nodes:                           # collector가 접속할 모든 인스턴스 (LB 대신)
  - { host: 10.0.0.21, tcp_port: 9000, http_port: 8123 }
  - { host: 10.0.0.21, tcp_port: 9001, http_port: 8124 }   # 한 서버 2인스턴스(ring)도 가능
  - { host: 10.0.0.22, tcp_port: 9000, http_port: 8123 }
  # ...
clickhouse_admin_user: "default"
clickhouse_admin_password: "{{ vault_clickhouse_admin_password }}"
otel_ch_writer_user: "otel_writer"
otel_ch_writer_password: "{{ vault_otel_ch_writer_password }}"
```

비밀번호는 Ansible Vault 로 보관하는 것을 권장합니다.

```bash
ansible-vault create inventories/prod/group_vars/vault.yml
#   vault_clickhouse_admin_password: ...
#   vault_otel_ch_writer_password: ...
```

### 4.2 배포

```bash
ansible-playbook -i inventories/prod/hosts.yml site.yml            # 전체 (+ --ask-vault-pass)
ansible-playbook -i inventories/prod/hosts.yml site.yml --tags schema      # 스키마만
ansible-playbook -i inventories/prod/hosts.yml site.yml --tags collector   # collector만
ansible-playbook -i inventories/prod/hosts.yml site.yml --tags collector --limit web-3   # 서버 추가
```

플레이북이 하는 일:

1. **스키마** (컨트롤러 → 응답하는 첫 번째 ClickHouse 노드의 HTTP 포트, `ON CLUSTER` 로 전체 반영)
   - `system.clusters` 로 샤드 수를 확인해 레이아웃 결정 (`otel_ch_layout: auto`)
   - 같은 이름의 테이블이 다른 엔진으로 이미 있으면 (예: 가이드대로 수동 생성한 1샤드용 테이블) **중단**하고 알려줌
   - DB, 테이블 6종(+ Distributed 6종), 쓰기 전용 계정(`INSERT`, `SHOW COLUMNS`) 생성
   - 모든 인스턴스에 테이블이 다 있는지 확인
   - 쓰기 계정으로 테스트 행을 INSERT → 해당 샤드의 모든 레플리카에 복제됐는지 확인 → 삭제
2. **collector** (수집 서버마다)
   - 각 ClickHouse 노드 native 포트 연결 확인 (하나도 안 되면 실패, 일부만 안 되면 경고)
   - 컨트롤러에서 RPM 1회 다운로드 + SHA-256 검증 → 서버로 복사 → `dnf` 설치
   - `/var/log/journal` 생성(저널 영구 저장), `config.yaml` 생성(`otelcol-contrib validate` 통과 시에만 반영)
   - 비밀번호는 `/etc/otelcol-contrib/clickhouse.env` (0600 root) → systemd `EnvironmentFile`
   - 서비스 시작 후, 이 호스트의 메트릭이 ClickHouse에 들어왔는지 확인

다시 실행해도 변경이 없으면 `changed=0` 입니다 (멱등).

### 4.3 주요 변수

전체 목록과 설명은 `roles/*/defaults/main.yml` 에 있습니다.

| 변수 | 기본값 | 설명 |
|---|---|---|
| `clickhouse_cluster_name` | (필수) | `remote_servers` 의 클러스터 이름 |
| `clickhouse_nodes` | (필수) | `host`, `tcp_port`(9000), `http_port`(8123) 목록 |
| `otel_ch_layout` | `auto` | `auto` / `replicated` / `sharded` |
| `otel_ch_sharding_key` | `rand()` | 호스트별로 한 샤드에 모으려면 `cityHash64(ResourceAttributes['host.name'])` |
| `otel_ch_ttl_days` | `30` | 보존 기간(일), `0` 은 무제한 |
| `otel_ch_database` | `otel` | 데이터베이스 이름 |
| `otelcol_version` | `0.166.0` | otelcol-contrib 버전 |
| `otel_collection_interval` | `30s` | hostmetrics 수집 주기 |
| `otel_hostmetrics_scrapers` | cpu, load, memory, disk, filesystem, network, paging, processes | 스크레이퍼 |
| `otel_hostmetrics_optional_metrics` | cpu/memory/filesystem `*.utilization` | 기본 비활성 메트릭 중 켤 것 (사용률 게이지) |
| `otel_journald_enabled` | `true` | systemd 저널 수집 |
| `otel_journald_units` | `[]` | 특정 유닛만 (비우면 전체) |
| `otel_journald_priority` | `info` | 이 우선순위 이상만 |
| `otel_journald_parse` | `true` | `MESSAGE`→Body, `PRIORITY`→Severity, unit/identifier/pid→LogAttributes |
| `otel_filelog_include` | `[]` | 추가로 수집할 로그 파일 glob (예: `/var/log/clickhouse-server/*.log`) |
| `otel_collector_extra_groups` | `[]` | 위 파일을 읽기 위한 보조 그룹 (예: `[clickhouse]`) |
| `otel_resource_attributes` | `{}` | 모든 레코드에 붙일 속성 (예: `deployment.environment.name: prod`) |
| `otel_ch_endpoint_rotate` | `true` | collector별로 endpoint 목록 회전 + `in_order` (`false`: 같은 목록 + `round_robin`) |
| `otel_ch_tls` | `false` | native TLS 포트(9440 등) 사용 시 `true` |

### 4.4 오프라인 컨트롤러

`otelcol-contrib_<버전>_linux_<amd64|arm64>.rpm` 을 `./.cache/` 에 미리 넣어 두면 다운로드 없이 사용합니다
(체크섬 확인을 끄려면 `otelcol_verify_checksum: false`).

## 5. 확인 쿼리

```sql
-- 호스트별 최근 수집 현황 (Distributed 테이블 = 클러스터 전체)
SELECT ResourceAttributes['host.name'] AS host, count() AS rows, max(TimeUnix) AS last
FROM otel.otel_metrics_sum
WHERE TimeUnix > now() - INTERVAL 10 MINUTE
GROUP BY host ORDER BY host;

-- CPU 사용률(%) — 분당 (system.cpu.utilization: 상태별 비율 0..1)
SELECT ResourceAttributes['host.name'] AS host,
       toStartOfMinute(TimeUnix) AS t,
       round(100 * (1 - sumIf(Value, Attributes['state'] = 'idle') / sum(Value)), 1) AS cpu_pct
FROM otel.otel_metrics_gauge
WHERE MetricName = 'system.cpu.utilization' AND TimeUnix > now() - INTERVAL 30 MINUTE
GROUP BY host, t ORDER BY t DESC, host LIMIT 20;

-- 메모리 사용률(%) — 최신값
SELECT ResourceAttributes['host.name'] AS host, round(100 * argMax(Value, TimeUnix), 1) AS mem_used_pct
FROM otel.otel_metrics_gauge
WHERE MetricName = 'system.memory.utilization' AND Attributes['state'] = 'used'
  AND TimeUnix > now() - INTERVAL 10 MINUTE
GROUP BY host ORDER BY host;

-- 파일시스템 사용률(%) 상위
SELECT ResourceAttributes['host.name'] AS host, Attributes['mountpoint'] AS mount,
       round(100 * argMax(Value, TimeUnix), 1) AS used_pct
FROM otel.otel_metrics_gauge
WHERE MetricName = 'system.filesystem.utilization' AND TimeUnix > now() - INTERVAL 10 MINUTE
GROUP BY host, mount ORDER BY used_pct DESC LIMIT 20;

-- 최근 에러 로그
SELECT Timestamp, ResourceAttributes['host.name'] AS host,
       LogAttributes['systemd.unit'] AS unit, LogAttributes['syslog.identifier'] AS ident, Body
FROM otel.otel_logs
WHERE SeverityNumber >= 17 AND Timestamp > now() - INTERVAL 1 HOUR
ORDER BY Timestamp DESC LIMIT 50;

-- 샤드/레플리카 분포: 같은 샤드의 레플리카는 행 수가 같아야 함
SELECT getMacro('shard') AS shard, hostName() AS host, tcpPort() AS port, count() AS rows
FROM clusterAllReplicas('<cluster>', otel.otel_metrics_sum_local)
GROUP BY shard, host, port ORDER BY shard, host;

-- 복제 상태 / Distributed 전송 대기
SELECT hostName(), table, is_readonly, active_replicas, total_replicas, queue_size
FROM clusterAllReplicas('<cluster>', system.replicas) WHERE database = 'otel';
SELECT hostName(), table, data_files, error_count, last_exception
FROM clusterAllReplicas('<cluster>', system.distribution_queue) WHERE database = 'otel';
```

collector 상태:

```bash
systemctl status otelcol-contrib
journalctl -u otelcol-contrib -f
curl -s localhost:8888/metrics | grep -E 'otelcol_exporter_(sent|send_failed)_(metric_points|log_records)'
```

## 6. 장애 시 동작

- collector의 시작 인스턴스가 내려가면 목록의 다음 인스턴스로 연결해 계속 적재합니다.
  Distributed 테이블은 `internal_replication=true` 이므로 해당 샤드의 살아있는 레플리카로 보내고,
  내려갔던 레플리카는 재기동 후 Keeper를 통해 자동으로 따라잡습니다.
- 복구된 인스턴스로는 연결이 다시 맺어질 때 돌아갑니다 (커넥션 수명 만료 또는 collector 재시작).
- 모든 인스턴스가 응답하지 않으면 exporter가 `retry_on_failure` (최대 `otel_exporter_retry_max_elapsed_time`, 기본 300s)
  동안 메모리 큐(`otel_exporter_queue_size`)에 보관하며 재시도합니다.

> 검증 환경(3서버 ring, 3샤드 x 2레플리카, 6인스턴스, collector 3대):
> - 평상시: collector 3대가 각각 sdw1:9000 / sdw2:9000 / sdw3:9000 으로만 INSERT (인스턴스별 9~11회 / 3분)
> - sdw2:9000 을 100초간 중지: 해당 collector가 목록의 다음인 sdw2:9001 로 전환, 다른 collector는 영향 없음,
>   3대 모두 30초 주기 데이터 누락 없음(drop 0), 재기동 후 같은 샤드의 레플리카 행 수 일치

## 7. 제거

```bash
ansible-playbook -i inventories/prod/hosts.yml uninstall.yml                    # collector만 제거
ansible-playbook -i inventories/prod/hosts.yml uninstall.yml -e otel_drop_schema=true   # + DB/계정 삭제 (복구 불가)
```

## 8. 참고

- **시각화**: Grafana의 공식 ClickHouse 플러그인(`grafana-clickhouse-datasource`)이 이 스키마(OTel 테이블)를 그대로 인식합니다.
  Grafana는 Distributed 테이블(`otel.otel_logs` 등)을 조회하도록 설정하세요.
- **트레이스**: 필요하면 같은 패턴(`<table>_local` ReplicatedMergeTree + `<table>` Distributed)으로
  `otel_traces` 를 추가하고 `otlp` 리시버를 켜면 됩니다.
- **버전 변경**: `otelcol_version` 을 올리면 RPM이 교체됩니다. exporter 스키마가 바뀐 버전이면
  `roles/otel_clickhouse_schema/templates/*.sql.j2` 도 해당 버전의 `clickhouseexporter/internal/sqltemplates` 와 맞춰 주세요.
