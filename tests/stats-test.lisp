(in-package #:cache-backend-redis/tests)

;;; #28: hits and misses of CACHE-GET, counted in the client.

(defun %counting-cache ()
  "A cache on a fake server, and a function that gives the commands sent."
  (let* ((commands '())
         (send (fake-redis-send-fn (make-fake-redis))))
    (values (make-redis-cache-backend :send-fn (lambda (parts)
                                                 (push (first parts) commands)
                                                 (funcall send parts)))
            (lambda () (reverse commands)))))

(deftest hits-and-misses-are-counted
  (multiple-value-bind (c commands) (%counting-cache)
    (ok (equal '(:hits 0 :misses 0) (cache-protocol:cache-stats c)))
    (cache-protocol:cache-get c "k")
    (cache-protocol:cache-put c "k" "")
    (cache-protocol:cache-get c "k")
    (cache-protocol:cache-get c "k")
    (ok (equal '(:hits 2 :misses 1) (cache-protocol:cache-stats c)) "an empty string is a hit")
    (ok (equal '("GET" "SET" "GET" "GET") (funcall commands)) "CACHE-STATS asks the server nothing")
    (ok (eq c (cache-protocol:cache-reset-stats c)))
    (ok (equal '(:hits 0 :misses 0) (cache-protocol:cache-stats c)))))

(deftest only-cache-get-is-counted
  (let ((c (%counting-cache)))
    (cache-protocol:cache-incr c "n")
    (cache-protocol:cache-cas c "k" nil "v")
    (ok (signals (cache-protocol:cache-cas c "k" "other" "w") 'cache-protocol:cache-cas-mismatch))
    (cache-protocol:cache-delete c "k")
    (ok (equal '(:hits 0 :misses 0) (cache-protocol:cache-stats c)))))

(deftest a-failed-look-up-is-neither
  (let ((c (make-redis-cache-backend
            :send-fn (lambda (parts)
                       (declare (ignore parts))
                       (make-resp-error "WRONGTYPE Operation against a key")))))
    (ok (signals (cache-protocol:cache-get c "k") 'cache-protocol:cache-error))
    (ok (equal '(:hits 0 :misses 0) (cache-protocol:cache-stats c)))))

(deftest each-object-has-its-own-counters
  (let* ((send (fake-redis-send-fn (make-fake-redis)))
         (a (make-redis-cache-backend :send-fn send))
         (b (make-redis-cache-backend :send-fn send)))
    (cache-protocol:cache-get a "k")
    (ok (equal '(:hits 0 :misses 0) (cache-protocol:cache-stats b)))))

(deftest counters-of-a-cache-shared-between-threads
  (let* ((c (make-redis-cache-backend :send-fn (constantly :resp-null)))
         (threads (loop repeat 4
                        collect (bt2:make-thread
                                 (lambda ()
                                   (loop repeat 500 do (cache-protocol:cache-get c "k")))))))
    (mapc #'bt2:join-thread threads)
    (ok (equal '(:hits 0 :misses 2000) (cache-protocol:cache-stats c)))))
