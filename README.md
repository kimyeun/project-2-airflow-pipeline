# Airflow Financial ETL Pipeline

Apache Airflow로 오케스트레이션하는 금융 데이터 ETL 파이프라인

![Python](https://img.shields.io/badge/Python-3.11-blue)
![Airflow](https://img.shields.io/badge/Apache_Airflow-2.8-017CEE)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-blue)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED)

---

## 파이프라인 구조

```
[yfinance / FRED API]
        │
        ▼
  extract_stocks / extract_macro
  - 주식 OHLCV 5종목 1년치
  - 거시경제 지표 5종 3년치
  - XCom으로 다음 태스크에 전달
        │
        ▼
  validate_stocks / validate_macro
  - 결측값 · 이상치 · 범위 검증
        │
        ▼
  transform_and_load_stocks / transform_and_load_macro
  - 파생 지표 계산 (MA7, MA30, 변동성, YoY)
  - PostgreSQL Upsert
        │
        ▼
  notify_success
  - Slack Webhook 완료 알림
```

**DAG 의존성 그래프**
```
extract_stocks >> validate_stocks >> transform_and_load_stocks ──┐
                                                                  ├──▶ notify_success
extract_macro  >> validate_macro  >> transform_and_load_macro  ──┘
```

---

## 수집 데이터

| 구분 | 항목 | 소스 |
|------|------|------|
| 주식 | AAPL, MSFT, GOOGL, AMZN, META (OHLCV) | yfinance |
| 거시경제 | GDP, CPI, 실업률, 기준금리, 10년 국채 | FRED API |

---

## 실행 결과

- Airflow UI (localhost:8080) 정상 동작 확인
- 평일 오전 9시(KST) 자동 스케줄 실행
- 전체 태스크 `success` 상태 확인

---

## 기술 스택

| 역할 | 기술 |
|------|------|
| 오케스트레이션 | Apache Airflow 2.8 |
| 언어 | Python 3.11 |
| 데이터 수집 | yfinance, FRED REST API, requests |
| 데이터 처리 | pandas, numpy |
| 데이터베이스 | PostgreSQL 15, SQLAlchemy |
| 컨테이너 | Docker, Docker Compose |
| 알림 | Slack Webhook |

---

## 빠른 시작

```bash
# 1. 환경 변수 설정
cp .env.example .env
# .env 파일에 FRED_API_KEY, SLACK_WEBHOOK_URL 입력

# 2. Airflow 초기화 및 실행
docker-compose up --build

# 3. Airflow UI 접속
# http://localhost:8080  (admin / admin)
# DAG: financial_etl
```

---

## 프로젝트 구조

```
project-2-airflow-pipeline/
├── dags/
│   └── financial_etl_dag.py  # Airflow DAG 정의 + ETL 로직
├── sql/
│   └── create_tables.sql     # stock_prices, macro_indicators DDL
├── docker-compose.yml        # Airflow + PostgreSQL 컨테이너
├── .env.example
└── README.md
```

---

## project-1과의 차이점

| 항목 | project-1 | project-2 |
|------|-----------|-----------|
| 실행 방식 | 단순 Python 스크립트 | Airflow DAG (태스크 단위 관리) |
| 스케줄링 | 수동 실행 | 평일 오전 9시 자동 실행 |
| 모니터링 | 콘솔 로그 | Airflow UI (DAG 그래프, 로그) |
| 재실행 | 전체 재실행 | 실패한 태스크만 재실행 |
| 데이터 전달 | 함수 간 반환값 | XCom (태스크 간 메시지 전달) |
