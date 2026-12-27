(defsystem "cache-backend-redis"
  :version "0.6.0"
  :description "Redis/Valkey backend for cache-protocol, on redis-protocol (host/port or redis:// URL with AUTH, SELECT, TLS; or an injected stream / send-fn)"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ((:version "cache-protocol" "0.4.0") (:version "redis-protocol" "0.1.0")
               (:version "serdes-protocol" "0.5.0") (:version "concurrency-protocol" "0.2.0"))
  :serial t
  :pathname "src"
  :components ((:file "package")
               (:file "codec")
               (:file "connection")
               (:file "backend"))
  :in-order-to ((test-op (test-op "cache-backend-redis/tests"))))

(defsystem "cache-backend-redis/tests"
  :depends-on ("cache-backend-redis" "encoding-protocol" "flexi-streams" (:version "rove" "0.15.1") (:version "rove-fixtures" "0.1.2") "usocket" "io-socket"
               "bordeaux-threads" (:version "sexp-protocol" "0.7.0"))
  :pathname "tests"
  :serial t
  :components ((:file "package")
               (:file "resp3-test")
               (:file "backend-test")
               (:file "wire-test")
               (:file "connect-test")
               (:file "connection-test")
               (:file "live-test")
               (:file "retries-test")
               (:file "evidence-r2-test")
               (:file "round3-test")
               (:file "evidence-r3-test")
               (:file "round4-test")
               (:file "b2-adv1-test")
               (:file "leftovers-test")
               (:file "values-test")
               (:file "stats-test"))
  :perform (test-op (o c)
             (unless (symbol-call :rove :run c)
               (error "tests failed for ~A" (component-name c)))))
