#### DB Migration CLI

```
It's a migration tool — manages database schema changes as versioned SQL files. Every change to your schema is a numbered migration file. You never modify the database manually.
Each migration has an up (apply) and down (rollback). They run in order. golang-migrate tracks which migrations have been applied in a schema_migrations table it manages automatically.

> go install -tags 'postgres' github.com/golang-migrate/migrate/v4/cmd/migrate@latest
```

#### Apply migrations

```
> make migrate-up                          # apply all pending
> make migrate-down                        # rollback last
> make migrate-create name=create_buckets  # create new migration files
```

