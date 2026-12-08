(in-package #:cache-backend-redis)

;;; redis-protocol signals REDIS-ERRORs; this backend's callers get
;;; cache-protocol conditions. The translation runs in HANDLER-BIND, so
;;; redis-protocol's restarts (USE-VALUE on bad UTF-8, RECONNECT) stay
;;; available to the caller's handlers.

(defmacro %with-cache-errors (&body body)
  "Run BODY; a REDIS-CONNECTION-ERROR becomes CACHE-CONNECTION-ERROR (same
message and cause), any other REDIS-ERROR a CACHE-ERROR (same message and key)."
  `(handler-bind ((redis-protocol:redis-connection-error
                    (lambda (e)
                      (error 'cache-connection-error
                             :message (redis-protocol:redis-error-message e)
                             :cause (redis-protocol:redis-connection-error-cause e))))
                  (redis-protocol:redis-error
                    (lambda (e)
                      (error 'cache-error
                             :key (redis-protocol:redis-error-key e)
                             :message (redis-protocol:redis-error-message e)))))
     ,@body))

(defun encode-resp3 (value stream)
  "redis-protocol:encode-resp3 with cache-protocol conditions."
  (%with-cache-errors (redis-protocol:encode-resp3 value stream)))

(defun decode-resp3 (stream &key skip-push)
  "redis-protocol:decode-resp3 with cache-protocol conditions. → the value."
  (%with-cache-errors (values (redis-protocol:decode-resp3 stream :skip-push skip-push))))

(defun encode-resp3-to-octets (value)
  (%with-cache-errors (redis-protocol:encode-resp3-to-octets value)))

(defun encode-resp3-to-string (value)
  (%with-cache-errors (redis-protocol:encode-resp3-to-string value)))

(defun encode-resp3-command (parts)
  (%with-cache-errors (redis-protocol:encode-resp3-command parts)))

(defun decode-resp3-from-octets (octets)
  (%with-cache-errors (values (redis-protocol:decode-resp3-from-octets octets))))

(defun decode-resp3-from-string (string)
  (%with-cache-errors (values (redis-protocol:decode-resp3-from-string string))))

(defun %wire-text (x)
  "redis-protocol:wire-text (X as Redis wire text) with cache-protocol conditions."
  (%with-cache-errors (wire-text x)))

(defun %utf8-string (octets)
  (%with-cache-errors (utf8-string octets)))
