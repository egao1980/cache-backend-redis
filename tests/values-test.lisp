(in-package #:cache-backend-redis/tests)

;;; #21: values are text unless the backend has a :serializer. Text mode
;;; refuses what it cannot write as text (NIL, T, lists, other objects)
;;; instead of storing their printed form; a serdes backend round-trips
;;; Lisp data, read back without the Lisp reader.

(defun %serialized-cache (serializer)
  (let ((fake (make-fake-redis)))
    (values (make-redis-cache-backend :send-fn (fake-redis-send-fn fake) :serializer serializer)
            fake)))

(deftest memoization-requires-a-serializer
  (let ((text (%serialized-cache nil))
        (typed (%serialized-cache (sexp-protocol:make-sexp-backend))))
    (ng (cache-protocol:cache-preserves-values-p text))
    (ok (cache-protocol:cache-preserves-values-p typed))
    (ok (signals (cache-protocol:memoize #'identity :cache text)
                 'cache-protocol:cache-error))))

(deftest-parametrize memoize-over-a-serialized-store-keeps-the-value
    ((what result)
     ("an integer" 40)
     ("NIL" nil)
     ("a list" '(1 "a"))
     ("a string" "40")
     ("a float" 1.5d0))
  (let* ((c (%serialized-cache (sexp-protocol:make-sexp-backend)))
         (calls 0)
         (f (cache-protocol:memoize (lambda (x) (declare (ignore x)) (incf calls) result)
                                    :cache c :key (lambda (x) (format nil "m~A" x)))))
    (let ((first (funcall f 1))
          (second (funcall f 1)))
      (ok (equal result first) what)
      (ok (equal first second) (format nil "~A: ~S, then ~S" what first second))
      (ok (= 1 calls) (format nil "~A: computed once" what)))))

(deftest a-serializer-by-format-name
  (let ((c (%serialized-cache :sexp)))
    (cache-protocol:cache-put c "k" '(1 2 3))
    (ok (equal '(1 2 3) (cache-protocol:cache-get c "k")))))

(deftest an-unknown-serializer-is-refused
  (ok (signals (make-redis-cache-backend :send-fn #'identity :serializer :no-such-format)
               'cache-protocol:cache-error)))

(deftest a-stored-value-is-never-evaluated
  (multiple-value-bind (c fake) (%serialized-cache (sexp-protocol:make-sexp-backend))
    (let ((plain (make-redis-cache-backend :send-fn (fake-redis-send-fn fake))))
      (cache-protocol:cache-put plain "k" "#.(error \"evaluated\")")
      (let ((e (handler-case (progn (cache-protocol:cache-get c "k") nil)
                 (error (e) e))))
        (ok (typep e 'cache-protocol:cache-error)
            (format nil "read-eval syntax is a cache-error (got ~S)" e))
        (ok (not (search "evaluated" (princ-to-string e))) "nothing ran")))))

(deftest-parametrize text-mode-refuses-values-it-cannot-write-as-text
    ((value)
     (nil)
     (t)
     ('(1 "a"))
     (#(1 2))
     (#p"/tmp/x"))
  (multiple-value-bind (c fake sent) (%recording-cache)
    (declare (ignore fake))
    (let ((e (handler-case (progn (cache-protocol:cache-put c "k" value) nil)
               (cache-protocol:cache-error (e) e))))
      (ok (typep e 'cache-protocol:cache-error) (format nil "cache-put ~S → cache-error (~A)" value e))
      (ok (null (funcall sent)) "nothing sent"))))

(deftest text-mode-sends-octets-as-they-are
  (multiple-value-bind (c fake sent) (%recording-cache)
    (declare (ignore fake))
    (let ((octets (coerce #(104 105) '(simple-array (unsigned-byte 8) (*)))))
      (cache-protocol:cache-put c "k" octets)
      (ok (equalp octets (third (first (funcall sent)))) "the octets, not their printed form")
      (ok (equal "hi" (cache-protocol:cache-get c "k"))))))

(deftest text-mode-keeps-strings-and-numbers
  (multiple-value-bind (c fake) (%cache)
    (declare (ignore fake))
    (cache-protocol:cache-put c "s" "v")
    (cache-protocol:cache-put c "n" 42)
    (ok (equal "v" (cache-protocol:cache-get c "s")))
    (ok (equal "42" (cache-protocol:cache-get c "n")) "text mode: numbers come back as text")
    (ok (eql 43 (cache-protocol:cache-incr c "n")))))

(deftest serialized-cas-and-incr
  (let ((c (%serialized-cache (sexp-protocol:make-sexp-backend))))
    (cache-protocol:cache-put c "k" '(1 "a"))
    (ok (equal '(2) (cache-protocol:cache-cas c "k" '(1 "a") '(2))))
    (ok (equal '(2) (cache-protocol:cache-get c "k")))
    (cache-protocol:cache-put c "n" 5)
    (ok (eql 6 (cache-protocol:cache-incr c "n")))
    (ok (eql 6 (cache-protocol:cache-get c "n")))))
