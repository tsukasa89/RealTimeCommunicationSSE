# RealTimeCommunicationSSE

# Build
```
./gradlew clean build
```

# JUnit (Report + カバレッジ)
```
./gradlew clean test
```

# 静的解析
## SpotBugs
バイトコード解析により潜在的バグやコード臭を検出  
```
./gradlew clean spotbugsMain
```

## PMD
ソースコード解析でコーディング規約違反や冗長なコードを検出  
```
./gradlew clean pmd7Check
```

## OWASP Dependency-Check
初回は database ダウンロードに時間がかかる  
```
./gradlew clean dependencyCheckAnalyze --info --warning-mode all
```

# 負荷テスト
## k6
### k6 インストール
- Windows（管理者権限）
    ```
    PS> choco install k6
    ```
- Linux
    ```
    $ sudo apt install k6
    ```

### 実行
- 接続負荷テスト
  ```
  ./gradlew loadTestConnect
  ```

- SSE 接続 + publish(Redis)
  ```
  ./gradlew loadTestScenario
  ```

## Java
- SSE 接続 + publish + 受信
  ```
  ./gradlew loadTest
  ```
