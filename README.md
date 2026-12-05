# MySQL HA 랩 · 페일오버 · 복제 지연 · 시점 복구(PITR) 실험

MySQL 8.4 세 대(GTID 복제), ProxySQL, 직접 만든 페일오버 컨트롤러, Prometheus·Grafana를
docker compose로 띄우고, 일부러 장애를 내서 **쓰기 중단 시간과 데이터 유실을 숫자로** 확인하는 랩입니다.

```
앱 ─▶ ProxySQL :6033 ─(쓰기 hg10)─▶ mysql1 (source) ──binlog──▶ mysql2, mysql3 (replica)
                     └(읽기 hg20)─▶ mysql2, mysql3
failover.py : 감지 → 레플리카 교차 확인 → GTID로 선출 → 승격 → 재연결
mysqld_exporter ×3 + ProxySQL → Prometheus(알림 5개) → Grafana(:3000)
```

## 실행

```bash
pip install pymysql
docker compose up -d                 # 9개 컨테이너
experiments/lab_reset.sh             # 노드 초기화 + 복제 연결 (반동기: --semisync)
python3 tools/failover.py            # 다른 터미널에서 컨트롤러 실행
docker compose kill mysql1           # 소스를 죽여 보기
```
Grafana: http://localhost:3000 (MySQL HA lab 대시보드) · Prometheus: http://localhost:9090/alerts

| 경로 | 내용 |
|---|---|
| `tools/failover.py` | 페일오버 컨트롤러 (약 150줄) |
| `tools/writer.py` | 부하 생성기. 성공 응답을 받은 쓰기 id를 전부 기록 → 유실 계산 |
| `tools/setup_replication.py` | GTID 복제 연결, 반동기(AFTER_SYNC) 설정 |
| `experiments/exp1_failover.py` | 실험 1: 소스 강제 종료 (비동기/반동기 × 정상/혼잡 링크) |
| `experiments/exp2_lag_routing.py` | 실험 2: 레플리카 지연 → ProxySQL 읽기 제외, 알림 |
| `experiments/exp3_pitr.sh` | 실험 3: XtraBackup + binlog로 DROP 직전까지 복구 |
| `experiments/exp4_election.py` | 실험 4: 상황별 승격 대상 고르기 (정책 비교) |
| `results/` | 측정 결과 (json, txt) |
| `prometheus/alerts.yml` | MySQLDown, NoWritableSource, SplitBrain, ReplicationStopped, ReplicationLagHigh |

## 설계 포인트
- **펜싱**: 모든 노드는 `SET PERSIST super_read_only=ON`으로 부팅. 승격은 `SET GLOBAL`만 써서, 죽었다 살아난 옛 소스는 쓰기를 받지 못함.
- **오탐 방지**: 컨트롤러만 소스와 끊긴 경우를 막기 위해, 레플리카 IO 스레드도 소스를 잃었을 때만 장애로 확정. `replica_net_timeout=4`로 레플리카가 빨리 알아채게 함.
- **선출**: IO 스레드를 멈추고 받은 relay log를 `WAIT_FOR_EXECUTED_GTID_SET`으로 끝까지 적용한 뒤, `GTID_SUBSET`으로 나머지를 모두 포함하는 노드를 고름.
- **ProxySQL은 호출하지 않음**: `mysql_replication_hostgroups`가 read_only를 0.5초마다 보고 새 소스를 쓰기 그룹으로 옮김.

## 승격 정책 (failover.py 옵션)
누구를 새 소스로 올릴지는 상황마다 다릅니다.

| 옵션 | 의미 |
|---|---|
| `--policy lossless` (기본) | 어느 레플리카든 받은 트랜잭션은 잃지 않는다. 필요하면 적용이 끝날 때까지 기다린다 |
| `--policy fastest` | 가장 빨리 쓰기를 받을 수 있는 레플리카를 바로 올린다. 다른 레플리카에만 있던 트랜잭션은 잃는다 |
| `--never mysql3` | 승격 금지 (지연 백업 레플리카, 저사양, 다른 리전 등) |
| `--prefer mysql2` | 조건이 같으면 먼저 고른다 |
| catch-up (기본 켜짐, `--no-catch-up`으로 끔) | 고른 서버에 없는 트랜잭션이 다른 레플리카에 있으면, 그 레플리카에서 먼저 복제해 온 뒤 승격 |
| `--errant-check` | 소스를 거치지 않고 레플리카에 직접 쓰인 트랜잭션(errant GTID)을 찾아, 후보에는 같은 GTID의 빈 트랜잭션을 넣어 퍼지지 않게 하고 그 레플리카는 재구축 대상으로 뺀다 |

승격 후 새 소스에 없는 트랜잭션을 가진 레플리카는 다시 붙이지 않고 "재구축 필요"로 남깁니다(붙이면 데이터가 갈라짐).

## 실험하며 찾은 문제
1. **STOP REPLICA가 정확히 60초 멈춤**: IO 스레드가 트랜잭션 중간에 끊기면 적용 스레드가 오지 않을 나머지를 기다림. 완료된 트랜잭션은 이미 적용했으므로 적용 스레드(`thread/sql/replica_sql`)를 KILL한 뒤 STOP.
2. **ProxySQL 2.7.3의 지연 감시가 MySQL 8.4에서 조용히 동작하지 않음**: `SHOW SLAVE STATUS`(8.4에서 제거)를 써서 `monitor.mysql_server_replication_lag_log`에 문법 에러만 남고 서버는 ONLINE 유지. 3.0.13으로 올려 해결.
3. **mysql:8.4 이미지에는 mysqlbinlog가 없음**: PITR의 binlog 검색·재생은 percona-xtrabackup 이미지의 mysqlbinlog로 수행.

## 한계
노트북/VM 한 대 위의 컨테이너라 네트워크 지연·디스크 특성이 실제 서버와 다릅니다. 숫자는 비교용이며, 혼잡 링크는 tc htb 대역 제한(4 Mbit)으로 흉내 냈습니다(이 커널에 netem 없음).
