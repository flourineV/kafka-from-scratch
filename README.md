# MiniKafka

A pet project: rebuilding Kafka from scratch in Java 21 to understand how it works.

## Running

```powershell
.\mvnw.cmd test                                                    # build + test
.\mvnw.cmd -q compile; java -cp target\classes io.minikafka.Main   # or run Main.java from your IDE
```

## References

- Sample repo: `../build-your-own-kafka` (read it for ideas, don't copy it)
- Kafka protocol: https://kafka.apache.org/protocol
