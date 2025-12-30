# docker

```
namespace/
├─ compose.yml
├─ nginx/
│   ├─ nginx.conf
|   └─ html/
|       └─ index.html, js, css
└─ app/
    └─ app.jar
```

Angular で `ng build` した成果物を `/nginx/html` に配置する

SpringBoot で `gradlew build` した成果物を `/app` に配置する

namespace-a
```
画面
http://localhost:8080/namespace-a/

通知 RestAPI
curl  -X POST \
  'http://localhost:8080/namespace-a/sse/notify' \
  --header 'Content-Type: application/json' \
  --data-raw '{
  "userId": "user-123",
  "data":
    { "message": "通知メッセージ namespace-a" }
}'

```

namespace-b
```
画面
http://localhost:8080/namespace-b/

通知 RestAPI
curl  -X POST \
  'http://localhost:8080/namespace-b/sse/notify' \
  --header 'Content-Type: application/json' \
  --data-raw '{
  "userId": "user-123",
  "data":
    { "message": "通知メッセージ namespace-b" }
}'
```
