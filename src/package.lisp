(defpackage #:cache-backend-redis
  (:use #:cl #:cache-protocol)
  ;; The RESP3 codec and the connection live in redis-protocol; this
  ;; package re-exports what it always exported, with cache-protocol
  ;; conditions (see %WITH-CACHE-ERRORS).
  (:import-from #:redis-protocol
                #:resp-null #:resp-true #:resp-false
                #:resp-error #:resp-error-p #:resp-error-message #:make-resp-error
                #:resp-simple-string #:resp-simple-string-p #:resp-simple-string-value
                #:make-resp-simple-string
                #:resp-map #:resp-map-p #:resp-map-pairs #:make-resp-map
                #:resp-set #:resp-set-p #:resp-set-members #:make-resp-set
                #:*max-bulk-length* #:*max-line-length* #:*max-nesting-depth*
                #:reconnect #:wire-text #:utf8-string)
  (:export #:resp-null
           #:resp-true
           #:resp-false
           #:resp-error
           #:resp-error-p
           #:resp-error-message
           #:make-resp-error
           #:resp-simple-string
           #:resp-simple-string-p
           #:resp-simple-string-value
           #:make-resp-simple-string
           #:resp-map
           #:resp-map-p
           #:resp-map-pairs
           #:make-resp-map
           #:resp-set
           #:resp-set-p
           #:resp-set-members
           #:make-resp-set

           #:encode-resp3
           #:decode-resp3
           #:encode-resp3-to-string
           #:decode-resp3-from-string
           #:encode-resp3-command
           #:encode-resp3-to-octets
           #:decode-resp3-from-octets
           #:*max-bulk-length*
           #:*max-line-length*

           #:+cas-lua+

           #:redis-cache-backend
           #:make-redis-cache-backend
           #:use-redis-cache-backend
           #:redis-cache-backend-stream
           #:redis-cache-backend-send-fn
           #:redis-cache-backend-host
           #:redis-cache-backend-port
           #:redis-cache-backend-username
           #:redis-cache-backend-db
           #:redis-cache-backend-tls
           #:redis-cache-backend-retries
           #:redis-cache-backend-connected-p
           #:parse-redis-url
           #:with-redis-cache
           #:reconnect

           #:fake-redis
           #:make-fake-redis
           #:fake-redis-dispatch
           #:fake-redis-send-fn
           #:fake-redis-password
           #:*max-nesting-depth*
           #:redis-cache-backend-serializer))

(in-package #:cache-backend-redis)
