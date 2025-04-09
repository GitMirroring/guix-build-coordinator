;;; Guix Build Coordinator
;;;
;;; Copyright © 2020 Christopher Baines <mail@cbaines.net>
;;;
;;; This file is part of the guix-build-coordinator.
;;;
;;; The Guix Build Coordinator is free software; you can redistribute
;;; it and/or modify it under the terms of the GNU General Public
;;; License as published by the Free Software Foundation; either
;;; version 3 of the License, or (at your option) any later version.
;;;
;;; The Guix Build Coordinator is distributed in the hope that it will
;;; be useful, but WITHOUT ANY WARRANTY; without even the implied
;;; warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
;;; See the GNU General Public License for more details.
;;;
;;; You should have received a copy of the GNU General Public License
;;; along with the guix-data-service.  If not, see
;;; <http://www.gnu.org/licenses/>.

(define-module (guix-build-coordinator guix-data-service)
  #:use-module (srfi srfi-1)
  #:use-module (srfi srfi-11)
  #:use-module (srfi srfi-71)
  #:use-module (ice-9 match)
  #:use-module (ice-9 exceptions)
  #:use-module (rnrs bytevectors)
  #:use-module (json)
  #:use-module (web uri)
  #:use-module (web client)
  #:use-module (web response)
  #:use-module (knots timeout)
  #:use-module (knots non-blocking)
  #:use-module (guix-build-coordinator utils)
  #:use-module (guix-build-coordinator datastore)
  #:export (send-build-event-to-guix-data-service

            send-events-for-all-builds
            send-events-for-selected-builds))

(define (at-most max-length lst)
  "If LST is shorter than MAX-LENGTH, return it and the empty list; otherwise
return its MAX-LENGTH first elements and its tail."
  (let loop ((len 0)
             (lst lst)
             (result '()))
    (match lst
      (()
       (values (reverse result) '()))
      ((head . tail)
       (if (>= len max-length)
           (values (reverse result) lst)
           (loop (+ 1 len) tail (cons head result)))))))

(define %max-cached-connections
  ;; Maximum number of connections kept in cache by
  ;; 'open-connection-for-uri/cached'.
  16)

(define* (open-socket-for-uri/cached
          uri #:key fresh? verify-certificate? (cache '()))
  "Return a connection for URI, possibly reusing a cached
 connection.
When FRESH? is true, delete any cached connections for URI and open a new one.
Return #f if URI's scheme is 'file' or #f.

When VERIFY-CERTIFICATE? is true, verify HTTPS server certificates."
  (define host (uri-host uri))
  (define scheme (uri-scheme uri))
  (define key (list host scheme (uri-port uri)))

  (and (not (memq scheme '(file #f)))
       (match (assoc-ref cache key)
         (#f
          ;; Open a new connection to URI and evict old entries from
          ;; CACHE, if any.
          (let ((socket
                 (non-blocking-open-socket-for-uri
                  uri
                  #:verify-certificate? verify-certificate?))
                (new-cache evicted
                           (at-most (- %max-cached-connections 1) cache)))
            (for-each (match-lambda
                        ((_ . port)
                         (false-if-exception (close-port port))))
                      evicted)
            (set! cache (alist-cons key socket new-cache))
            socket))
         (socket
          (if (or fresh? (port-closed? socket))
              (begin
                (false-if-exception (close-port socket))
                (set! cache (alist-delete key cache))
                (open-socket-for-uri/cached uri
                                            #:verify-certificate?
                                            verify-certificate?
                                            #:cache cache))
              (begin
                ;; Drain input left from the previous use.
                (drain-input socket)
                socket))))))

(define* (call-with-cached-connection uri proc #:key cache)
  (let ((port (open-socket-for-uri/cached uri #:cache cache)))
    (with-exception-handler
        (lambda (exn)
          (close-port port)
          (raise-exception exn))
      (lambda ()
        (proc port)))))

(define* (send-build-event-to-guix-data-service target-url event
                                                #:key (connection-cache '())
                                                keep-alive?)
  (send-build-events-to-guix-data-service target-url
                                          (list event)
                                          #:connection-cache connection-cache
                                          #:keep-alive? keep-alive?))

(define* (send-build-events-to-guix-data-service
          target-url events
          #:key (connection-cache '())
          keep-alive?)
  (with-port-timeouts
   (lambda ()
     (call-with-cached-connection
      (string->uri target-url)
      (lambda (port)
        (let* ((response
                body
                (http-post target-url
                           #:body
                           (scm->json-string
                            `((items . ,(list->vector events))))
                           #:port port
                           ;; Guile doesn't treat JSON as text, so decode the
                           ;; body manually
                           #:decode-body? #f
                           #:keep-alive? keep-alive?))
               (code
                (response-code response)))
          (match (assq 'connection (response-headers response))
            (('connection 'close)
             (close-port port))
            (_ #f))

          (unless (and (>= code 200)
                       (< code 300))
            (raise-exception
             (make-exception-with-message
              (simple-format #f "code: ~A response: ~A"
                             code
                             (utf8->string body)))))))
      #:cache connection-cache))
   #:timeout 10))

(define (events-for-build datastore build-details)
  (define build-id
    (assq-ref build-details 'uuid))

  (define derivation-name
    (assq-ref build-details 'derivation-name))

  `(((type       . build)
     (event      . scheduled)
     (build_id   . ,build-id)
     (derivation . ,derivation-name)
     ,@(or
        (and=>
         (datastore-find-derivation-output-details
          datastore
          (assq-ref build-details 'derivation-name))
         (lambda (output-details)
           `((derivation_outputs
              . ,(list->vector
                  (map
                   (lambda (output-details)
                     `((output . ,(assq-ref output-details 'output))
                       (name   . ,(assq-ref output-details 'name))
                       ,@(if (assq-ref output-details 'hash)
                             `((hash_algorithm . ,(assq-ref output-details
                                                            'hash-algorithm))
                               (hash           . ,(assq-ref output-details
                                                            'hash)))
                             '())
                       (recursive . ,(assq-ref output-details 'recursive?))))
                   output-details))))))
        '())
     ,@(let ((created-at (assq-ref build-details 'created-at)))
         (if created-at
             `((timestamp . ,(string->number
                              (strftime "%s"
                                        (assq-ref build-details 'created-at)))))
             '())))

    ,@(map
       (lambda (start-time-and-agent)
         `((type       . build)
           (event      . started)
           (build_id   . ,build-id)
           (derivation . ,derivation-name)
           (timestamp  . ,(string->number
                           (strftime "%s"
                                     (assq-ref start-time-and-agent
                                               'start-time))))))
       (reverse
        (datastore-find-build-starts datastore build-id)))

    ,@(let ((result-details (datastore-find-build-result datastore build-id)))
        (if result-details
            `(((type       . build)
               (event      . ,(let ((result (assq-ref result-details 'result)))
                                (cond
                                 ((string=? result "success") 'succeeded)
                                 ((string=? result "failure") 'failed)
                                 (else
                                  (error "unknown result")))))
               (build_id   . ,build-id)
               (derivation . ,derivation-name)
               ,@(let ((end-time (assq-ref build-details 'end-time)))
                   (if end-time
                       `((timestamp . ,(string->number
                                        (strftime "%s"
                                                  (assq-ref build-details
                                                            'end-time)))))
                       '()))))
            '()))))

(define (send-events-for-all-builds datastore target-url)
  (define connection-cache '())

  (datastore-for-each-build
   datastore
   (lambda (build-id)
     (simple-format #t "~A\n" build-id)
     (let ((events
            (events-for-build
             datastore
             (datastore-find-build datastore build-id))))
       (retry-on-error
        (lambda ()
          (send-build-events-to-guix-data-service
           target-url
           events
           #:connection-cache connection-cache
           #:keep-alive? #t))
        #:times 3
        #:delay-seconds 20)))))

(define (send-events-for-selected-builds datastore target-url . criteria)
  (let ((connection-cache '())
        (all-build-details
         (apply
          datastore-fold-builds
          datastore
          cons
          '()
          criteria)))

    (pair-fold
     (lambda (p result)
       (let ((build-details (car p)))
         (simple-format #t "~A\n" (assq-ref build-details 'uuid))
         (let ((events (events-for-build datastore build-details)))
           (retry-on-error
            (lambda ()
              (send-build-events-to-guix-data-service
               target-url
               events
               #:connection-cache connection-cache
               #:keep-alive? (not (null? (cdr p)))))
            #:times 3
            #:delay-seconds 20))
         (+ 1 result)))
     0
     all-build-details)))
