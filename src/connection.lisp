(in-package #:cache-backend-redis)

;;; The backend is a redis-protocol connection (it owns its socket with
;;; :host / :url, or uses a caller's :stream / :send-fn) that is also a
;;; cache-protocol backend.

(defclass redis-cache-backend (redis-protocol:redis-connection cache-backend)
  ()
  (:documentation
   "cache-protocol backend over RESP3: a REDIS-PROTOCOL:REDIS-CONNECTION.
With HOST it owns a connection (see MAKE-REDIS-CACHE-BACKEND); with STREAM
or SEND-FN it uses the caller's channel. Commands are serialized by a
lock, so one backend can be shared between threads."))

(defun redis-cache-backend-stream (backend)
  (redis-protocol:redis-connection-stream backend))

(defun (setf redis-cache-backend-stream) (stream backend)
  (setf (redis-protocol:redis-connection-stream backend) stream))

(defun redis-cache-backend-send-fn (backend)
  (redis-protocol:redis-connection-send-fn backend))

(defun (setf redis-cache-backend-send-fn) (fn backend)
  (setf (redis-protocol:redis-connection-send-fn backend) fn))

(defun redis-cache-backend-host (backend) (redis-protocol:redis-connection-host backend))
(defun redis-cache-backend-port (backend) (redis-protocol:redis-connection-port backend))
(defun redis-cache-backend-username (backend) (redis-protocol:redis-connection-username backend))
(defun redis-cache-backend-db (backend) (redis-protocol:redis-connection-db backend))
(defun redis-cache-backend-tls (backend) (redis-protocol:redis-connection-tls backend))
(defun redis-cache-backend-retries (backend) (redis-protocol:redis-connection-retries backend))

(defun redis-cache-backend-connected-p (backend)
  "True while BACKEND holds an open connection it manages."
  (redis-protocol:redis-connection-connected-p backend))

(defun parse-redis-url (url)
  "REDIS-PROTOCOL:PARSE-REDIS-URL: redis://[[user]:password@]host[:port][/db][?db=N]
\(rediss:// for TLS), read the way redis-py's from_url reads it. → plist
:host :port :username :password :db :tls. A bad URL signals CACHE-ERROR
that prints it with the password and query values masked."
  (%with-cache-errors (redis-protocol:parse-redis-url url)))

(defun make-redis-cache-backend (&rest args &key &allow-other-keys)
  "A RESP3 backend. Either:
 - :HOST [:PORT 6379] [:USERNAME] [:PASSWORD] [:DB 0] [:TLS] or :URL
   \"redis://user:pass@host:port/db\" (\"rediss://\" for TLS; see
   PARSE-REDIS-URL): the backend owns a connection. It connects on first
   use, sends HELLO 3 (with AUTH and SETNAME), SELECT DB. Once it has had a
   connection, a dropped socket (or a refused reconnect) is retried on a
   new connection, up to RETRIES resends: the first at once, then after
   RETRY-DELAY seconds, doubled each time, capped at 2 s. CONNECT-TIMEOUT
   (seconds, NIL for none) bounds the connect, the TLS handshake and each
   command. Explicit keywords win over URL parts. TLS-VERIFY is cl+ssl's
   :VERIFY (:REQUIRED by default). CL:CLOSE or WITH-REDIS-CACHE releases
   the connection.
 - :STREAM, an (unsigned-byte 8) stream the caller owns, or
 - :SEND-FN, a function of the command list returning the decoded reply.
A caller's channel (:STREAM or :SEND-FN, only one of them) takes none of
the connection options: :HOST, :URL, :PORT, :USERNAME, :PASSWORD, :DB,
:TLS, :TLS-VERIFY and :CLIENT-NAME (non-NIL) signal CACHE-ERROR rather
than be ignored, since no handshake runs on it. Keywords: see
REDIS-PROTOCOL:REDIS-CONNECTION-INITARGS."
  (%with-cache-errors
    (apply #'make-instance 'redis-cache-backend
           (apply #'redis-protocol:redis-connection-initargs 'make-redis-cache-backend args))))

(defun use-redis-cache-backend (&rest args &key &allow-other-keys)
  (setf cache-protocol:*cache-backend* (apply #'make-redis-cache-backend args)))

(defmacro with-redis-cache ((var &rest args) &body body)
  "Bind VAR to (MAKE-REDIS-CACHE-BACKEND ,@ARGS) around BODY, then CLOSE it."
  `(let ((,var (make-redis-cache-backend ,@args)))
     (unwind-protect (progn ,@body)
       (close ,var))))

(defun %command (backend parts &key (key (second parts)))
  "Send PARTS. → the raw reply. An error reply signals CACHE-ERROR with the
server's text and KEY (by default the command's first argument); a
transport failure CACHE-CONNECTION-ERROR with a RECONNECT restart."
  (%with-cache-errors (redis-protocol:redis-call backend parts :key key)))
