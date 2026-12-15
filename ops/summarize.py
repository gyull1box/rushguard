"""Offline incident triage. Only fixed categories and numeric aggregates reach Ollama."""
import argparse
from collections import Counter
import json
import re
import urllib.request

PATTERNS = {
    "PG 결과 불명": r"PG result unknown",
    "PG 응답 지연": r"HttpTimeoutException|request timed out",
    "PG 서비스 불가": r"PG HTTP 503",
    "이벤트 발행 실패": r"Kafka publish failed",
    "재고 대조 필요": r"Reconcile (Redis )?stock|Uncertain stock claim",
    "DB 교착": r"Deadlock found|DeadlockLoser",
    "커넥션 획득 지연": r"Connection is not available|Connection timed out",
    "트랜잭션 시간 초과": r"TransactionTimedOutException",
    "오류 로그": r"\bERROR\b",
}


def evidence(log, report):
    counts = Counter()
    for line in log:
        for name,pattern in PATTERNS.items():
            if re.search(pattern,line,re.I):
                counts[name] += 1
    facts = {"로그 패턴별 줄 수":dict(counts)}
    for field, key in [("technical_errors","rate"),("deferred","count"),("order_ms","p(99)"),
                       ("payment_ms","p(99)"),("settlement","passed"),("settlement","pending"),
                       ("settlement","dbWaitSeconds"),("settlement","undelivered")]:
        value = report.get(field,{}).get(key)
        if isinstance(value,(float,int)):
            facts[field+"."+key] = value
    return facts


def summarize(model, facts):
    prompt = ("로컬 타임딜 장애 분석. 관측 사실, 가설, 검증 순서 세 항목으로 짧게 답하라. "
              "로그 줄 수는 거래 수와 다르다. 근거 없는 수치와 원인을 만들지 마라. "
              + json.dumps(facts,ensure_ascii=False))
    request = urllib.request.Request("http://127.0.0.1:11434/api/generate",
        data=json.dumps(dict(model=model,prompt=prompt,stream=False,options={"temperature":0})).encode(),
        headers={"Content-Type":"application/json"})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=90) as res:
        return json.load(res)["response"]


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("log",type=argparse.FileType("r",encoding="utf-8"))
    cli.add_argument("--report",type=argparse.FileType("r",encoding="utf-8"))
    cli.add_argument("--model",help="Already installed local Ollama model")
    args = cli.parse_args()
    facts = evidence(args.log,json.load(args.report) if args.report else {})
    print(json.dumps(facts,ensure_ascii=False,indent=2))
    if args.model:
        try:
            print(summarize(args.model,facts))
        except (OSError,KeyError,ValueError):
            print("로컬 Ollama 응답 없음. 위 집계만 사용하세요.")
