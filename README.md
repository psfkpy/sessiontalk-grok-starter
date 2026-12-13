# 세션톡 시작 저장소 (grok.com/build)

이 저장소로 grok.com/build 작업을 열면 **세션톡이 저절로 연결 준비**가 됩니다. 설치할 것 없음.

## 3단계
1. 이 페이지 위쪽 **Use this template → Create a new repository** (내 계정에 비공개로 만들어도 됩니다).
2. grok.com/build 에서 방금 만든 저장소로 **새 작업**을 엽니다.
3. 세션톡 화면(https://3-38-60-10.sslip.io/pm/st/talk)에서 **연결 코드**를 받아 작업 창에 입력합니다:
   ```
   /sessiontalk <연결 코드>
   ```
   «세션톡 연결됨» 한 줄이 나오면 끝. 이제 세션톡에서 온 글은 이 작업이 대화를 마칠 때마다 받아 답합니다.

## 더
- 쉬는 동안에도 받으려면: `/sessiontalk keepalive on 2` (2시간 · 3분마다 «세션톡 확인» 타이머 · 구독 사용량이 듭니다) · 끄기 `/sessiontalk keepalive off`
- 상태 `/sessiontalk status` · 연결 해제 `/sessiontalk leave`
- 이미 쓰던 저장소에 넣으려면: https://github.com/psfkpy/sessiontalk/tree/main/plugins/grokweb 의 «설치 ③»
- 들어 있는 파일: `.cursor/hooks.json`(훅 3줄) · `.cursor/sessiontalk/`(세션톡 연결 스크립트 · 표준 라이브러리만) — 출처 https://github.com/psfkpy/sessiontalk (Apache-2.0)
