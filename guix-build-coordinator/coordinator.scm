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

(define-module (guix-build-coordinator coordinator)
  #:use-module (srfi srfi-1)
  #:use-module (srfi srfi-9)
  #:use-module (srfi srfi-9 gnu)
  #:use-module (srfi srfi-11)
  #:use-module (srfi srfi-19)
  #:use-module (srfi srfi-26)
  #:use-module (srfi srfi-43)
  #:use-module (srfi srfi-71)
  #:use-module (ice-9 ftw)
  #:use-module (ice-9 vlist)
  #:use-module (ice-9 match)
  #:use-module (ice-9 rdelim)
  #:use-module (ice-9 binary-ports)
  #:use-module (ice-9 suspendable-ports)
  #:use-module (ice-9 format)
  #:use-module (ice-9 atomic)
  #:use-module (ice-9 control)
  #:use-module (ice-9 threads)
  #:use-module (ice-9 exceptions)
  #:use-module (rnrs bytevectors)
  #:use-module (lzlib)
  #:use-module (gcrypt base16)
  #:use-module (gcrypt hash)
  #:use-module (system repl server)
  #:use-module (system repl command)
  #:use-module (system repl debug)
  #:use-module (web uri)
  #:use-module (web http)
  #:use-module (oop goops)
  #:use-module (logging logger)
  #:use-module (logging port-log)
  #:use-module (gcrypt random)
  #:use-module (fibers)
  #:use-module (fibers timers)
  #:use-module (fibers channels)
  #:use-module (fibers scheduler)
  #:use-module (fibers conditions)
  #:use-module (fibers operations)
  #:use-module (knots)
  #:use-module (knots timeout)
  #:use-module (knots parallelism)
  #:use-module (knots thread-pool)
  #:use-module (prometheus)
  #:use-module (guix store)
  #:use-module (guix base32)
  #:use-module (guix progress)
  #:use-module (guix derivations)
  #:use-module (guix build utils)
  #:use-module (guix-build-coordinator utils)
  #:use-module (guix-build-coordinator utils fibers)
  #:use-module (guix-build-coordinator config)
  #:use-module (guix-build-coordinator datastore)
  #:use-module (guix-build-coordinator build-allocator)
  #:use-module (guix-build-coordinator agent-messaging http server)
  #:use-module (guix-build-coordinator client-communication)
  #:export (make-agent-error            ; TODO Remove export once unused
            agent-error?
            agent-error-details

            client-error?
            client-error-details

            %build-coordinator

            make-build-coordinator
            build-coordinator-datastore
            build-coordinator-hooks
            build-coordinator-metrics-registry
            build-coordinator-allocation-strategy
            build-coordinator-logger
            build-coordinator-scheduler

            build-coordinator-listen-for-events
            build-coordinator-get-state-id

            %known-hooks

            %default-agent-uri
            %default-client-uri
            perform-coordinator-service-startup
            run-coordinator-service

            build-coordinator-datastore-excessive-write-delays-error?
            build-coordinator-check-for-datastore-excessive-write-delays

            submit-build
            cancel-build
            update-build-priority
            new-agent
            new-agent-password
            build-coordinator-unallocate-agent-builds
            set-agent-active
            update-agent-status
            build-coordinator-get-agent-latest-status
            fetch-builds
            agent-details
            trigger-build-allocation
            build-coordinator-prompt-hook-processing-for-event
            start-hook-processing-threads

            build-coordinator-update-metrics

            build-coordinator-allocation-plan-stats
            build-coordinator-trigger-build-allocation
            build-coordinator-list-allocation-plan-builds

            build-output-file-location
            build-log-file-destination
            build-log-file-location
            handle-build-start-report
            handle-build-result
            handle-setup-failure-report

            build-coordinator-check-and-correct-unprocessed-builds-all-inputs-built

            start-computing-output-hash-via-channel
            call-with-utility-thread))

(define-exception-type &agent-error &error
  make-agent-error
  agent-error?
  (details agent-error-details))

(define-exception-type &client-error &error
  make-client-error
  client-error?
  (details client-error-details))

(define %build-coordinator
  (make-parameter #f))

(define-record-type <build-coordinator>
  (make-build-coordinator-record datastore hooks metrics-registry
                                 allocation-strategy allocator-channel
                                 logger)
  build-coordinator?
  (datastore            build-coordinator-datastore)
  (hooks                build-coordinator-hooks)
  (hook-condvars        build-coordinator-hook-condvars
                        set-build-coordinator-hook-condvars!)
  (background-job-conditions
   build-coordinator-background-job-conditions
   set-build-coordinator-background-job-conditions!)
  (metrics-registry     build-coordinator-metrics-registry)
  (allocation-strategy  build-coordinator-allocation-strategy)
  (trigger-build-allocation
   build-coordinator-trigger-build-allocation
   set-build-coordinator-trigger-build-allocation!)
  (allocator-channel    build-coordinator-allocator-channel)
  (logger               build-coordinator-logger)
  (events-channel       build-coordinator-events-channel
                        set-build-coordinator-events-channel!)
  (get-state-id         build-coordinator-get-state-id-proc
                        set-build-coordinator-get-state-id-proc!)
  (scheduler            build-coordinator-scheduler
                        set-build-coordinator-scheduler!)
  (agent-status-channel build-coordinator-agent-status-channel
                        set-build-coordinator-agent-status-channel!)
  (utility-thread-pool  build-coordinator-utility-thread-pool
                        set-build-coordinator-utility-thread-pool!))

(set-record-type-printer!
 <build-coordinator>
 (lambda (build-coordinator port)
   (display "#<build-coordinator>" port)))

(define %command-duration-histogram-buckets
  (list 0.1 0.25 0.5 1 2.5 5 10 15 30 45 60 120 240 (inf)))

(define %known-hooks
  '(build-submitted
    build-started
    build-success
    build-failure
    build-canceled
    build-missing-inputs
    build-submit-outputs))

(define (make-events-channel datastore)
  (let* ((submission-channel (make-channel))
         (listener-channels-box (make-atomic-box vlist-null))

         (buffer-size 10000)
         (event-buffer (make-vector buffer-size))

         (current-state-id-and-event-buffer-index-box
          (make-atomic-box (cons 0 -1))))

    (define (get-state-id)
      (match (atomic-box-ref
              current-state-id-and-event-buffer-index-box)
        ((current-state-id . event-buffer-index)
         current-state-id)))

    (define (spawn-fiber-for-listener callback
                                      after-state-id
                                      submission-channel
                                      listener-channel
                                      listening-finished-channel)
      (spawn-fiber
       (lambda ()
         (let loop ((last-sent-state-id after-state-id))
           (let ((new-state-id
                  (with-exception-handler
                      (lambda (exn)
                        (put-message submission-channel
                                     (list 'remove-listener
                                           listener-channel))

                        (put-message listening-finished-channel #t)

                        #f)
                    (lambda ()
                      (with-exception-handler
                          (lambda (exn)
                            (if (and
                                 (exception-with-origin? exn)
                                 (string=? (exception-origin exn)
                                           "fport_write"))
                                #f
                                (print-backtrace-and-exception/knots exn))
                            (raise-exception exn))
                        (lambda ()
                          (match (atomic-box-ref
                                  current-state-id-and-event-buffer-index-box)
                            ((current-state-id . event-buffer-index)
                             (let ((event-count-to-send
                                    (- current-state-id last-sent-state-id)))
                               (for-each
                                (lambda (index index-state-id)
                                  (match (vector-ref event-buffer index)
                                    ((event-state-id event-name data)

                                     (when (not (= event-state-id index-state-id))
                                       (error "listener behind"))

                                     (callback event-state-id event-name data))))
                                (map (lambda (i)
                                       (modulo i buffer-size))
                                     (iota event-count-to-send
                                           (- event-buffer-index
                                              (- event-count-to-send 1))))
                                (iota event-count-to-send
                                      (+ 1 last-sent-state-id))))

                             current-state-id)))))
                    #:unwind? #t)))

             (unless (eq? #f new-state-id)
               (get-message listener-channel)
               (loop new-state-id)))))
       #:parallel? #t))

    (define (store-event event-name data)
      (match (atomic-box-ref
              current-state-id-and-event-buffer-index-box)
        ((current-state-id . event-buffer-index)
         (let ((new-state-id (+ 1 current-state-id))
               (new-event-index
                (modulo
                 (+ 1 event-buffer-index)
                 buffer-size)))

           (vector-set! event-buffer
                        new-event-index
                        (list new-state-id event-name data))

           (atomic-box-set! current-state-id-and-event-buffer-index-box
                            (cons new-state-id
                                  new-event-index))))))

    (spawn-fiber
     (lambda ()
       (while #t
         (match (get-message submission-channel)
           (('new-listener callback requested-after-state-id
                           listening-finished-channel)

            (let ((listener-channel (make-channel))
                  (after-state-id
                   (match (atomic-box-ref
                           current-state-id-and-event-buffer-index-box)
                     ((current-state-id . event-buffer-index)
                      (if requested-after-state-id
                          (if (> requested-after-state-id
                                 current-state-id)
                              current-state-id
                              (max 0
                                   requested-after-state-id))
                          current-state-id)))))
              (atomic-box-set!
               listener-channels-box
               (vhash-consq listener-channel
                            #t
                            (atomic-box-ref listener-channels-box)))

              (spawn-fiber-for-listener callback
                                        after-state-id
                                        submission-channel
                                        listener-channel
                                        listening-finished-channel)))

           (('remove-listener listener-channel)
            (atomic-box-set!
             listener-channels-box
             (vhash-delq listener-channel
                         (atomic-box-ref listener-channels-box))))

           ((event-name data)
            (store-event event-name data)

            (vhash-fold
             (lambda (listener-channel val res)
               (spawn-fiber
                (lambda ()
                  (put-message listener-channel #t))
                #:parallel? #t)
               #f)
             #f
             (atomic-box-ref listener-channels-box)))))))

    (values submission-channel
            get-state-id)))

(define (spawn-agent-status-fiber build-coordinator)
  (let ((channel (make-channel)))
    (spawn-fiber
     (lambda ()
       (let loop ((agent-statuses '())
                  (agent-status-update-times '()))
         (match (get-message channel)
           (('status-update reply agent-uuid details)
            (put-message reply #t)
            (loop
             (cons (cons agent-uuid
                         details)
                   (alist-delete agent-uuid
                                 agent-statuses
                                 string=?))
             (cons (cons agent-uuid
                         (current-time time-utc))
                   (alist-delete agent-uuid
                                 agent-status-update-times
                                 string=?))))
           (('get-agent-status reply agent-uuid)
            (let ((response
                   (list (assoc-ref agent-statuses agent-uuid)
                         (assoc-ref agent-status-update-times agent-uuid))))
              (put-message reply response))
            (loop agent-statuses
                  agent-status-update-times))))))
    channel))

(define (spawn-unallocate-builds-from-offline-agents-fiber build-coordinator)
  (define datastore
    (build-coordinator-datastore build-coordinator))

  (define offline-duration
    (make-time time-duration
               0
               (* 60 60 24)))

  (define coordinator-start-time
    (current-time time-utc))

  (spawn-fiber
   (lambda ()
     (while #t
       (sleep (* 5 60))

       (for-each
        (lambda (agent-details)
          (let* ((uuid (assq-ref agent-details 'uuid))
                 (status
                  update-time
                  (build-coordinator-get-agent-latest-status
                   build-coordinator
                   uuid))
                 (last-update-time-or-coordinator-start-time
                  (or update-time
                      coordinator-start-time)))
            (when (assq-ref agent-details 'active)
              (let ((time-since-last-status-update
                     (time-difference
                      (current-time time-utc)
                      last-update-time-or-coordinator-start-time)))
                (when (and
                       (time>=?
                        time-since-last-status-update
                        offline-duration)
                       (not
                        (null?
                         (datastore-list-agent-builds
                          datastore
                          uuid))))
                  (log-msg (build-coordinator-logger build-coordinator)
                           'INFO
                           "unallocating builds from agent "
                           uuid ", since last status update is from "
                           time-since-last-status-update " ago")
                  (build-coordinator-unallocate-agent-builds build-coordinator
                                                             uuid))))))
          (datastore-list-agents datastore))))))

(define (build-coordinator-send-event build-coordinator event-name data)
  (and=>
   (build-coordinator-scheduler build-coordinator)
   (lambda (scheduler)
     (spawn-fiber
      (lambda ()
        (put-message
         (build-coordinator-events-channel build-coordinator)
         (list event-name
               `(,@data
                 (timestamp . ,(date->string
                                (time-utc->date
                                 (current-time time-utc))
                                "~1 ~3"))))))
      scheduler
      #:parallel? #t))))

(define* (build-coordinator-listen-for-events build-coordinator callback
                                              #:key after-state-id)
  (let ((listening-finished-channel
         (make-channel)))
    (put-message
     (build-coordinator-events-channel build-coordinator)
     (list 'new-listener
           callback
           after-state-id
           listening-finished-channel))
    ;; This is designed to be useful in the controller, so this procedure
    ;; shouldn't exit until callback has finished being called
    (get-message listening-finished-channel)))

(define (build-coordinator-get-state-id build-coordinator)
  ((build-coordinator-get-state-id-proc build-coordinator)))

(define (build-coordinator-update-metrics build-coordinator)
  (define metrics-registry
    (build-coordinator-metrics-registry build-coordinator))

  (let ((utility-thread-pool-used-thread-metric
         (or (metrics-registry-fetch-metric
              metrics-registry
              "utility_thread_pool_used_thread_total")
             (make-gauge-metric
              metrics-registry
              "utility_thread_pool_used_thread_total"))))

    (and=> (build-coordinator-utility-thread-pool build-coordinator)
           (lambda (utility-thread-pool)
             (metric-set
              utility-thread-pool-used-thread-metric
              (vector-count
               (lambda (_ proc)
                 (->bool proc))
               (thread-pool-proc-vector utility-thread-pool)))))))

(define* (make-build-coordinator
          #:key
          database-uri-string
          (metrics-registry
           (make-metrics-registry
            #:namespace
            "guixbuildcoordinator"))
          (datastore
           (database-uri->datastore
            database-uri-string
            #:metrics-registry metrics-registry
            #:thread-pool-log-exception?
            (lambda (exn)
              (and (not (agent-error? exn))
                   (not (client-error? exn))))))
          hooks
          (allocation-strategy
           basic-build-allocation-strategy)
          (timestamp-log-output? #t))
  (and (or (list? hooks)
           (begin
             (simple-format
              #t "warning: guix-build-coordinator: hooks should be a list\n")
             #f))
       (for-each
        (match-lambda
          ((hook-name . hook)
           (unless (member hook-name %known-hooks)
             (simple-format
              #t "warning: guix-build-coordinator: hook name ~A not recognised
  it should be one of: ~A\n"
              hook-name
              (string-join (map symbol->string %known-hooks) ", ")))

           (unless (procedure? hook)
             (simple-format
              #t "warning: guix-build-coordinator: hook ~A value is not a procedure ~A\n"
              hook-name
              hook)))
          (unknown
           (simple-format
            #t "warning: guix-build-coordinator: hooks entry is not a pair: ~A\n"
            unknown)))
        hooks))

  (let* ((lgr      (make <logger>))
         (port-log (make <custom-port-log>
                     #:port (current-output-port)
                     #:formatter
                     ;; In guile-lib v0.2.8 onwards, the formatter is
                     ;; called with more arguments
                     (lambda args      ; lvl, time, str
                       (format #f "~a(~5a): ~a~%"
                               (if timestamp-log-output?
                                   (strftime "%F %H:%M:%S " (localtime
                                                             (second args)))
                                   "")
                               (first args)
                               (third args)))))
         (build-coordinator
          (make-build-coordinator-record datastore
                                         hooks
                                         metrics-registry
                                         allocation-strategy
                                         (make-channel)
                                         lgr)))

    (add-handler! lgr port-log)
    (open-log! lgr)

    build-coordinator))

(define* (perform-coordinator-service-startup build-coordinator
                                              #:key
                                              (update-datastore? #t)
                                              (pid-file #f)
                                              (trigger-build-allocation? #t)
                                              (parallel-hooks '()))
  (fluid-set! %file-port-name-canonicalization 'none)

  ;; The logger assumes this
  (set-port-encoding! (current-output-port) "UTF-8")

  (with-exception-handler
      (lambda (exn)
        (simple-format #t "failed enabling core dumps: ~A\n" exn))
    (lambda ()
      (setrlimit 'core #f #f))
    #:unwind? #t)

  (let ((core-file
         (string-append (getcwd) "/core"))
        (metric
         (make-gauge-metric (build-coordinator-metrics-registry
                             build-coordinator)
                            "core_dump_file_last_modified_seconds")))
    (when (file-exists? core-file)
      (metric-set metric
                  (stat:mtime (stat core-file)))))

  (with-exception-handler
      (lambda (exn)
        (simple-format #t "failed increasing open file limit: ~A\n" exn))
    (lambda ()
      (setrlimit 'nofile 4096 4096))
    #:unwind? #t)

  ;; TODO Work around this causing problems with backtraces
  ;; https://github.com/wingo/fibers/issues/76
  (set-record-type-printer!
   (@@ (fibers scheduler) <scheduler>)
   (lambda (scheduler port)
     (display "#<scheduler>" port)))

  (call-with-new-thread
   (lambda ()
     (set-thread-name "gc watcher")

     (add-hook!
      after-gc-hook
      (let ((last-gc-time-taken
             (assq-ref (gc-stats) 'gc-time-taken)))
        (lambda ()
          (let* ((gc-time-taken
                  (assq-ref (gc-stats) 'gc-time-taken))
                 (time-since-last
                  (/ (- gc-time-taken
                        last-gc-time-taken)
                     internal-time-units-per-second)))
            (when (> time-since-last 0.1)
              (format (current-error-port)
                      "after gc (additional time taken: ~f)\n"
                      time-since-last))
            (set! last-gc-time-taken
                  (assq-ref (gc-stats) 'gc-time-taken))))))
     (while #t
       (sleep 0.1))))

  (when update-datastore?
    (datastore-update (build-coordinator-datastore build-coordinator)))

  (set-build-coordinator-trigger-build-allocation!
   build-coordinator
   (make-build-allocator-thread build-coordinator))

  (when trigger-build-allocation?
    (trigger-build-allocation build-coordinator)))

(define %default-agent-uri (string->uri "http://0.0.0.0:8745"))
(define %default-client-uri (string->uri "http://127.0.0.1:8746"))

(define %default-repl-server-port
  ;; Default port to run REPL server on, if --listen-repl is provided
  ;; but no port is mentioned
  37146)

(define* (run-coordinator-service build-coordinator
                                  #:key
                                  (update-datastore? #t)
                                  (pid-file #f)
                                  (agent-communication-uri %default-agent-uri)
                                  (client-communication-uri %default-client-uri)
                                  secret-key-base
                                  (parallel-hooks '())
                                  listen-repl)
  (install-suspendable-ports!)

  (perform-coordinator-service-startup
   build-coordinator
   #:update-datastore? update-datastore?
   #:pid-file pid-file
   #:parallel-hooks parallel-hooks)

  (when listen-repl
    (parameterize ((%build-coordinator build-coordinator))
      (cond
       ((or (eq? #t listen-repl)
            (number? listen-repl))
        (let ((listen-repl
               (if (eq? #t listen-repl)
                   %default-repl-server-port
                   listen-repl)))
          (format (current-error-port)
                  "REPL server listening on port ~a~%"
                  listen-repl)
          (spawn-server (make-tcp-server-socket
                         #:port
                         (if (eq? #t listen-repl)
                             %default-repl-server-port
                             listen-repl)))))
       (else
        (format (current-error-port)
                "REPL server listening on ~a~%"
                listen-repl)
        (spawn-server (make-unix-domain-server-socket #:path listen-repl))))))

  (let ((utility-thread-pool
         (make-thread-pool
          4
          #:name "utility"
          #:delay-logger
          (let ((delay-metric
                 (make-histogram-metric
                  (build-coordinator-metrics-registry build-coordinator)
                  "utility_thread_pool_delay_seconds")))
            (lambda (seconds-delayed proc)
              (log-delay "utility thread channel"
                         seconds-delayed)
              (metric-observe delay-metric seconds-delayed)
              (when (> seconds-delayed 0.1)
                (format
                 (current-error-port)
                 "warning: utility thread channel delayed by ~1,2f seconds~%"
                 seconds-delayed)))))))

    (let ((metric
           (make-gauge-metric
            (build-coordinator-metrics-registry build-coordinator)
            "utility_thread_pool_thread_total")))
      (metric-set metric
                  (vector-length
                   (thread-pool-proc-vector utility-thread-pool))))

    (set-build-coordinator-utility-thread-pool!
     build-coordinator
     utility-thread-pool)

    (let ((finished? (make-condition)))
      (call-with-sigint
       (lambda ()
         (run-fibers
          (lambda ()
            (let* ((current (current-scheduler))
                   (schedulers
                    (cons current (scheduler-remote-peers current))))
              (for-each
               (lambda (i sched)
                 (spawn-fiber
                  (lambda ()
                    (catch 'system-error
                      (lambda ()
                        (set-thread-name
                         (string-append "fibers " (number->string i))))
                      (const #t)))
                  sched))
               (iota (length schedulers))
               schedulers))

            (define output-hash-channel
              (make-output-hash-channel
               build-coordinator))

            (set-build-coordinator-scheduler! build-coordinator
                                              (current-scheduler))

            (set-build-coordinator-agent-status-channel!
             build-coordinator
             (spawn-agent-status-fiber build-coordinator))

            (log-msg (build-coordinator-logger build-coordinator)
                     'INFO
                     "initialising metrics")
            (with-time-logging
                "datastore initialise metrics"
              (datastore-initialise-metrics! (build-coordinator-datastore
                                              build-coordinator)))

            (datastore-spawn-fibers
             (build-coordinator-datastore build-coordinator))

            (set-build-coordinator-hook-condvars!
             build-coordinator
             (start-hook-processing-threads build-coordinator
                                            parallel-hooks))

            (set-build-coordinator-background-job-conditions!
             build-coordinator
             (start-background-job-processing-fibers build-coordinator))

            (spawn-fiber-to-watch-for-deferred-builds build-coordinator)
            (spawn-fiber-to-automatically-clear-setup-failures build-coordinator)
            (spawn-build-allocation-plan-management-fiber build-coordinator)
            (spawn-unallocate-builds-from-offline-agents-fiber build-coordinator)

            (let ((events-channel
                   get-state-id
                   (make-events-channel
                    (build-coordinator-datastore build-coordinator))))

              (set-build-coordinator-events-channel!
               build-coordinator
               events-channel)
              (set-build-coordinator-get-state-id-proc!
               build-coordinator
               get-state-id))

            ;; Start the agent messaging server
            (match (uri-scheme agent-communication-uri)
              ('http
               (let ((host (uri-host agent-communication-uri))
                     (port (uri-port agent-communication-uri)))
                 (http-agent-messaging-start-server
                  port
                  host
                  secret-key-base
                  build-coordinator
                  output-hash-channel)
                 (log-msg 'INFO "listening on " host ":" port))))

            ;; Start the client messaging server
            (start-client-request-server
             secret-key-base
             (uri-host client-communication-uri)
             (uri-port client-communication-uri)
             build-coordinator
             utility-thread-pool)

            (when pid-file
              (call-with-output-file pid-file
                (lambda (port)
                  (simple-format port "~A\n" (getpid)))))

            ;; Guile seems to just stop listening on ports, so try to
            ;; monitor that internally and just quit if it happens
            (spawn-port-monitoring-fiber (uri-port agent-communication-uri)
                                         finished?)
            (spawn-port-monitoring-fiber (uri-port client-communication-uri)
                                         finished?)

            (wait finished?))
          #:hz 0
          #:parallelism 1))
       finished?))))

(define &build-coordinator-datastore-excessive-write-delays
  (make-exception-type '&build-coordinator-datastore-excessive-write-delays
                       &error
                       '()))

(define make-build-coordinator-datastore-excessive-write-delays-error
  (record-constructor &build-coordinator-datastore-excessive-write-delays))

(define build-coordinator-datastore-excessive-write-delays-error?
  (record-predicate &build-coordinator-datastore-excessive-write-delays))

(define (build-coordinator-check-for-datastore-excessive-write-delays
         build-coordinator)
  (when (datastore-excessive-write-delays?
         (build-coordinator-datastore build-coordinator))
    (raise-exception
     (make-build-coordinator-datastore-excessive-write-delays-error))))

(define* (submit-build build-coordinator derivation-file
                       #:key
                       requested-uuid
                       (priority 0)
                       (ignore-if-build-for-derivation-exists? #f)
                       (ignore-if-build-for-outputs-exists? #f)
                       (ensure-all-related-derivation-outputs-have-builds? #f)
                       skip-updating-derived-priorities?
                       (tags '())
                       defer-until
                       (read-drv
                        (lambda (derivation-name)
                          (datastore/read-derivation-from-file
                           (build-coordinator-datastore build-coordinator)
                           derivation-name))))
  (define datastore (build-coordinator-datastore build-coordinator))

  (define (build-for-derivation-exists?)
    (> (datastore-count-builds-for-derivation
        datastore
        derivation-file
        #:include-canceled? #f)
       0))

  (define (build-for-output-already-exists/with-derivation? derivation)
    (let ((system (derivation-system derivation))
          (outputs
           (map
            (match-lambda
              ((name . output)
               `((name . ,name)
                 (output . ,(derivation-output-path output)))))
            (derivation-outputs derivation))))
      (any
       (lambda (output-details)
         (let ((builds-for-output
                (datastore-list-builds-for-output-and-system
                 datastore
                 (assq-ref output-details 'output)
                 system
                 #:include-canceled? #f)))
           (not (null? builds-for-output))))
       outputs)))

  (define (build-for-output-already-exists?)
    (let ((system (datastore-find-derivation-system datastore
                                                    derivation-file)))
      (if (eq? #f system) ; derivation does not exist in database?
          (build-for-output-already-exists/with-derivation?
           (call-with-delay-logging read-drv
                                    #:threshold 10
                                    #:args (list derivation-file)))
          (any
           (lambda (output-details)
             (let ((builds-for-output
                    (datastore-list-builds-for-output-and-system
                     datastore
                     (assq-ref output-details 'output)
                     system
                     #:include-canceled? #f)))
               (not (null? builds-for-output))))
           (datastore-find-derivation-outputs datastore
                                              derivation-file)))))

  (define* (check-whether-to-store-build #:optional derivation)
    (cond
     ((and ignore-if-build-for-derivation-exists?
           (build-for-derivation-exists?))
      '((no-build-submitted . build-already-exists-for-this-derivation)))
     ((and ignore-if-build-for-outputs-exists?
           (if derivation
               (call-with-delay-logging
                build-for-output-already-exists/with-derivation?
                #:args (list derivation))
               (call-with-delay-logging build-for-output-already-exists?)))
      '((no-build-submitted . build-already-exists-for-a-output)))
     (else
      'continue)))

  (define* (store-build derivation-name
                        uuid
                        priority
                        tags
                        #:key skip-updating-other-build-derived-priorities)
    (datastore-insert-build datastore
                            uuid
                            derivation-name
                            priority
                            defer-until
                            #:skip-updating-other-build-derived-priorities
                            skip-updating-other-build-derived-priorities)
    (datastore-insert-unprocessed-hook-event datastore
                                             "build-submitted"
                                             (list uuid))
    (unless (null? tags)
      (datastore-insert-build-tags datastore
                                   uuid
                                   tags))
    #t)

  (define build-id
    (or requested-uuid
        (random-v4-uuid)))

  (define (build-perform-datastore-changes derivation derivations-lacking-builds)
    (lambda (_)
      ;; Check again now, since new builds could have been added since the
      ;; checks were made before the start of the transaction.
      (match (check-whether-to-store-build derivation)
        ('continue
         ;; Actually create a build, do this first so the derived priorities
         ;; for the builds inserted below are informed by this build.
         (store-build derivation-file
                      build-id
                      priority
                      tags
                      #:skip-updating-other-build-derived-priorities
                      skip-updating-derived-priorities?)

         (for-each
          (match-lambda
            ((related-derivation . related-uuid)
             ;; Double check at this point, within the transaction that no build
             ;; exists for this related derivation.
             ;;
             ;; This stops duplicate related builds from being submitted when
             ;; simultaneous submit build requests are being processed.
             (unless (datastore-build-exists-for-derivation-outputs?
                      datastore
                      related-derivation)

               (simple-format #t "submtiting ~A for related ~A\n"
                              related-uuid
                              related-derivation)
               (call-with-delay-logging
                store-build
                #:args (list related-derivation
                             related-uuid
                             ;; Let the scheduler take care of
                             ;; the prioritisation
                             0
                             tags
                             ;; Since this build's priority isn't important, this
                             ;; expensive part of inserting builds can be skipped
                             #:skip-updating-other-build-derived-priorities #t)))))
          derivations-lacking-builds)

         #t)
        (stop-reason
         stop-reason))))

  (call-with-duration-metric
   (build-coordinator-metrics-registry build-coordinator)
   "coordinator_submit_build_duration_seconds"
   (lambda ()
     (unless (derivation-path? derivation-file)
       (raise-exception
        (make-client-error 'invalid-derivation-file)))

     (string-for-each
      (lambda (c)
        (unless (or (char-alphabetic? c)
                    (char-numeric? c)
                    (member c '(#\+ #\- #\. #\_ #\? #\=)))
          (raise-exception
           (make-client-error 'invalid-character-in-derivation-file))))
      (store-path-base derivation-file))

     (match (check-whether-to-store-build)
       ('continue
        (let ((drv
               ;; If the dervation is missing from the database, read it and
               ;; enter it in to the database, so that listing related
               ;; derivations with no builds works
               (if (datastore-find-derivation datastore derivation-file)
                   #f
                   (call-with-delay-logging read-drv
                                            #:threshold 10
                                            #:args (list derivation-file)))))
          (when drv
            (datastore-store-derivation datastore drv))

          (let ((related-derivations-lacking-builds
                 (if ensure-all-related-derivation-outputs-have-builds?
                     (datastore-list-related-derivations-with-no-build-for-outputs
                      datastore
                      derivation-file)
                     '())))
            (match (datastore-call-with-transaction
                    datastore
                    (build-perform-datastore-changes
                     drv
                     ;; Do this here so it doesn't take time in the writer thread
                     (map
                      (lambda (related-drv)
                        ;; Generate the UUID's outside the transaction to save
                        ;; time too.
                        (cons related-drv (random-v4-uuid)))
                      related-derivations-lacking-builds))
                    #:priority 'low
                    #:duration-metric-name "store_build"
                    #:duration-metric-buckets %command-duration-histogram-buckets)
              (#t                         ; build submitted
               (build-coordinator-prompt-hook-processing-for-event
                build-coordinator
                'build-submitted)

               (build-coordinator-send-event
                build-coordinator
                'build-submitted
                `((id          . ,build-id)
                  (derivation  . ,derivation-file)
                  (priority    . ,priority)
                  (tags
                   . ,(list->vector
                       (map
                        (match-lambda
                          ((key . value)
                           `((key   . ,key)
                             (value . ,value))))
                        (if (vector? tags)
                            (vector->list tags)
                            tags))))
                  (defer_until . ,defer-until)))

               (trigger-build-allocation build-coordinator)

               `((build-submitted . ,build-id)))
              (stop-condition
               stop-condition)))))
       (stop-condition
        stop-condition)))
   #:buckets %command-duration-histogram-buckets))

(define* (cancel-build build-coordinator uuid
                       #:key (ignore-if-build-required-by-another? #t)
                       skip-updating-derived-priorities?)
  (define datastore (build-coordinator-datastore build-coordinator))

  (define (perform-operation)
    (let ((val
           (datastore-call-with-transaction
            datastore
            (lambda (db)
              (let ((build-details (datastore-find-build datastore uuid)))
                (unless build-details
                  (raise-exception
                   (make-client-error 'build-unknown)))

                (when (assq-ref build-details 'canceled)
                  (raise-exception
                   (make-client-error 'build-already-canceled)))

                (when (assq-ref build-details 'processed)
                  (raise-exception
                   (make-client-error 'build-already-processed))))

              (when (and ignore-if-build-required-by-another?
                         (datastore-build-required-by-another? datastore
                                                               uuid))
                (raise-exception
                 (make-transaction-rollback-exception
                  'skipped-as-build-required-by-another)))

              (build-coordinator-remove-build-from-allocation-plan
               build-coordinator
               uuid)
              (datastore-cancel-build datastore uuid)
              (datastore-insert-unprocessed-hook-event datastore
                                                       "build-canceled"
                                                       (list uuid))
              'build-canceled)
            #:priority 'low
            #:duration-metric-name "cancel_build"
            #:duration-metric-buckets %command-duration-histogram-buckets)))

      (when (eq? val 'build-canceled)
        (datastore-clear-setup-failures
         datastore
         #:build-uuid uuid)

        (unless skip-updating-derived-priorities?
          (datastore-update-unprocessed-builds-with-lower-derived-priorities
           datastore
           uuid
           #f))

        (trigger-build-allocation build-coordinator)

        (build-coordinator-prompt-hook-processing-for-event build-coordinator
                                                            'build-canceled)

        (build-coordinator-send-event
         build-coordinator
         'build-canceled
         `((id        . ,uuid))))

      val))

  (unless (datastore-find-build datastore uuid)
    (raise-exception
     (make-client-error 'build-unknown)))

  (if ignore-if-build-required-by-another?
      (let ((build-required
             ;; Do this check here outside the transaction to avoid having to
             ;; start a transaction if there are builds requiring this one
             ;;
             ;; It's important to repeat this check inside the transaction for
             ;; correctness.
             (datastore-build-required-by-another? datastore uuid)))
        (if build-required
            'skipped-as-build-required-by-another
            (perform-operation)))
      (perform-operation)))

(define* (update-build-priority build-coordinator uuid new-priority
                                #:key skip-updating-derived-priorities?
                                override-derived-priority)
  (define datastore (build-coordinator-datastore build-coordinator))

  (datastore-call-with-transaction
   datastore
   (lambda (db)
     (let ((build-details (datastore-find-build datastore uuid)))
       (unless build-details
         (raise-exception
          (make-client-error 'build-unknown)))

       (when (assq-ref build-details 'canceled)
         (raise-exception
          (make-client-error 'build-already-canceled)))

       (when (assq-ref build-details 'processed)
         (raise-exception
          (make-client-error 'build-already-processed))))

     (datastore-update-build-priority
      datastore
      uuid
      new-priority
      #:skip-updating-derived-priorities?
      skip-updating-derived-priorities?
      #:override-derived-priority override-derived-priority))
   #:priority 'low
   #:duration-metric-name "update_build_priority"
   #:duration-metric-buckets %command-duration-histogram-buckets)

  (trigger-build-allocation build-coordinator)

  #t)

(define* (new-agent datastore
                    #:key
                    requested-uuid
                    name
                    description)
  (let ((uuid (or requested-uuid
                  (random-v4-uuid))))
    (datastore-new-agent datastore
                         uuid
                         name
                         description)

    uuid))

(define* (new-agent-password datastore
                             #:key
                             agent)
  (let ((password (random-token)))
    (datastore-new-agent-password datastore
                                  agent
                                  password)
    password))

(define (set-agent-active coordinator agent-uuid active?)
  (datastore-set-agent-active (build-coordinator-datastore coordinator)
                              agent-uuid
                              active?)
  (trigger-build-allocation coordinator))

(define (build-coordinator-unallocate-agent-builds coordinator agent-uuid)
  (define datastore
    (build-coordinator-datastore coordinator))

  (datastore-call-with-transaction
   datastore
   (lambda _
     (let ((builds (datastore-list-agent-builds
                    datastore
                    agent-uuid)))
       (for-each
        (lambda (build-details)
          (datastore-remove-build-allocation
           datastore
           (assq-ref build-details 'uuid)
           agent-uuid))
        builds))))
  (trigger-build-allocation coordinator))

(define* (update-agent-status coordinator agent-uuid details)
  (define datastore
    (build-coordinator-datastore coordinator))

  (when (assoc-ref details "initial_status_update")
    (datastore-call-with-transaction
     datastore
     (lambda _
       (for-each
        (lambda (build)
          (when (assq-ref build 'canceled)
            (datastore-remove-build-allocation
             datastore
             (assq-ref build 'uuid)
             agent-uuid)))
        (datastore-list-agent-builds
         datastore
         agent-uuid)))))

  (let ((reply (make-channel)))
    (put-message (build-coordinator-agent-status-channel
                  coordinator)
                 (list 'status-update
                       reply
                       agent-uuid
                       details))
    (get-message reply))

  (build-coordinator-send-event
   coordinator
   "agent-status-update"
   details))

(define (build-coordinator-get-agent-latest-status coordinator agent-uuid)
  (let ((reply (make-channel)))
    (put-message (build-coordinator-agent-status-channel
                  coordinator)
                 (list 'get-agent-status reply agent-uuid))
    (match (get-message reply)
      ((details update-time)
       (values details
               update-time)))))

(define (trigger-build-allocation build-coordinator)
  ((build-coordinator-trigger-build-allocation build-coordinator)))

(define (build-coordinator-prompt-hook-processing-for-event build-coordinator
                                                            event-name)
  (and=> (assoc-ref (build-coordinator-hook-condvars build-coordinator)
                    event-name)
         (lambda (condvar)
           (cond
            ((condition-variable? condvar)
             (signal-condition-variable condvar))
            ((reusable-condition? condvar)
             (signal-reusable-condition!
              condvar
              (build-coordinator-scheduler build-coordinator)))
            (else
             (error
              (simple-format #f "unrecognised condvar ~A"
                             condvar))))
           #t)))

(define (update-build-allocation-plan build-coordinator)
  (define datastore
    (build-coordinator-datastore build-coordinator))

  (let* ((allocator-proc
          (build-coordinator-allocation-strategy build-coordinator))
         (new-plan
          (with-time-logging "computing new build allocation plan"
            (allocator-proc datastore
                            #:metrics-registry (build-coordinator-metrics-registry
                                                build-coordinator)))))
    (build-coordinator-replace-build-allocation-plan
     build-coordinator
     new-plan)

    (build-coordinator-send-event
     build-coordinator
     "allocation-plan-update"
     `((allocation_plan_counts
        . ,(map
            (match-lambda
              ((agent-id . builds)
               (cons agent-id (length builds))))
            new-plan))))
    #t))

(define (make-build-allocator-thread build-coordinator)
  (define mtx (make-mutex))
  (define v (make-condition-variable))
  (define allocation-needed (make-atomic-box #f))

  (define (trigger-build-allocation)
    (atomic-box-set! allocation-needed #t)
    (signal-condition-variable v))

  (define success-counter-metric
    (make-counter-metric
     (build-coordinator-metrics-registry build-coordinator)
     "allocator_allocations_total"))

  (define failure-counter-metric
    (make-counter-metric
     (build-coordinator-metrics-registry build-coordinator)
     "allocator_failures_total"))

  (define (update-build-allocation-plan-loop)
    (while #t
      (with-mutex mtx
        (let ((previous-allocation-needed-value
               (atomic-box-swap! allocation-needed #f)))
          (when (eq? #f previous-allocation-needed-value)
            (wait-condition-variable v mtx)
            (atomic-box-set! allocation-needed #f)))
        (call-with-duration-metric
         (build-coordinator-metrics-registry build-coordinator)
         "allocate_builds_duration_seconds"
         (lambda ()
           (with-exception-handler
               (lambda (exn)
                 (metric-increment failure-counter-metric)
                 (atomic-box-set! allocation-needed #t))
             (lambda ()
               (with-exception-handler
                   (lambda (exn)
                     (simple-format
                      (current-error-port)
                      "error in build allocator thread\n")
                     (print-backtrace-and-exception/knots exn)
                     (raise-exception exn))
                 (lambda ()
                   (update-build-allocation-plan build-coordinator)
                   (metric-increment success-counter-metric))))
             #:unwind? #t))
         #:buckets ((@@ (prometheus) exponential-histogram-buckets) ; TODO
                    #:start 1
                    #:end (* 30 60))))))

  (call-with-new-thread
   (lambda ()
     (catch 'system-error
       (lambda ()
         (set-thread-name "allocator"))
       (const #t))

     (with-exception-handler
         (lambda (exn)
           (simple-format (current-error-port)
                          "error: allocator thread: ~A\n"
                          exn)
           (exit 1))
       (lambda ()
         (update-build-allocation-plan-loop)))))

  trigger-build-allocation)

(define (spawn-build-allocation-plan-management-fiber coordinator)
  (define allocation-plan '())

  (define allocation-plan-metric
    (make-gauge-metric
     (build-coordinator-metrics-registry coordinator)
     "build_allocation_plan_total"
     #:labels '(agent_id)))

  (define (update-build-allocation-plan-metrics!)
    (for-each
     (match-lambda
       ((agent-id . builds)
        (metric-set allocation-plan-metric
                    (length builds)
                    #:label-values
                    `((agent_id . ,agent-id)))))
     allocation-plan)
    #t)

  (spawn-fiber
   (lambda ()
     (while #t
       (with-exception-handler
           (lambda _ #f)
         (lambda ()
           (with-exception-handler
               (lambda (exn)
                 (simple-format (current-error-port)
                                "exception in allocation plan fiber\n")
                 (print-backtrace-and-exception/knots exn)
                 (raise-exception exn))
             (lambda ()
               (match (get-message (build-coordinator-allocator-channel coordinator))
                 (('stats reply)
                  (put-message
                   reply
                   (map
                    (match-lambda
                      ((agent-id . builds)
                       (cons agent-id (length builds))))
                    allocation-plan)))
                 (('fetch-agent-plan agent-id reply)
                  (put-message
                   reply
                   (or (list-copy (assoc-ref allocation-plan agent-id))
                       '())))
                 (('fetch-plan reply)
                  (put-message reply
                               (map (match-lambda
                                      ((agent-id . builds)
                                       (cons agent-id
                                             (list-copy builds))))
                                    allocation-plan)))
                 (('remove-build uuid reply)
                  (set!
                   allocation-plan
                   (map
                    (match-lambda
                      ((agent-id . builds)
                       (cons agent-id
                             (remove
                              (lambda (build-uuid)
                                (string=? build-uuid uuid))
                              builds))))
                    allocation-plan))

                  (put-message reply #t))
                 (('replace new-plan reply)

                  (set! allocation-plan new-plan)

                  (update-build-allocation-plan-metrics!)

                  (put-message reply #t))))))
         #:unwind? #t)))))

(define (build-coordinator-allocation-plan-stats coordinator)
  (let ((reply (make-channel)))
    (put-message (build-coordinator-allocator-channel coordinator)
                 (list 'stats reply))
    (get-message reply)))

(define (build-coordinator-count-allocation-plan-builds coordinator agent-id)
  (or (assoc-ref (build-coordinator-allocation-plan-stats coordinator)
                 agent-id)
      0))

(define (build-coordinator-fetch-agent-allocation-plan coordinator agent-id)
  (let ((reply (make-channel)))
    (put-message (build-coordinator-allocator-channel coordinator)
                 (list 'fetch-agent-plan agent-id reply))
    (get-message reply)))

(define (build-coordinator-allocation-plan coordinator)
  (let ((reply (make-channel)))
    (put-message (build-coordinator-allocator-channel coordinator)
                 (list 'fetch-plan reply))
    (get-message reply)))

(define (build-coordinator-build-in-allocation-plan? coordinator uuid)
  (any
   (match-lambda
     ((agent-id . build-uuids)
      (->bool (member uuid build-uuids string=?))))
   (build-coordinator-allocation-plan coordinator)))

(define (build-coordinator-remove-build-from-allocation-plan coordinator uuid)
  (let ((reply (make-channel)))
    (put-message (build-coordinator-allocator-channel coordinator)
                 (list 'remove-build uuid reply))
    (get-message reply)))

(define (build-coordinator-replace-build-allocation-plan coordinator plan)
  (let ((reply (make-channel)))
    (put-message (build-coordinator-allocator-channel coordinator)
                 (list 'replace plan reply))
    (get-message reply)))

(define* (build-coordinator-list-allocation-plan-builds coordinator
                                                        agent-id
                                                        #:key limit
                                                        filter?)
  (define (take* lst i)
    (if (< (length lst) i)
        lst
        (take lst i)))

  (define datastore
    (build-coordinator-datastore coordinator))

  (define (build-data uuid
                      derivation-name
                      derived-priority
                      build-details)
    `((uuid             . ,uuid)
      (derivation_name  . ,derivation-name)
      (system           . ,(datastore-find-build-derivation-system
                            datastore
                            uuid))
      (priority         . ,(assq-ref build-details 'priority))
      (derived_priority . ,derived-priority)
      (tags . ,(vector-map
                (lambda (_ tag)
                  (match tag
                    ((key . value)
                     `((key   . ,key)
                       (value . ,value)))))
                (datastore-fetch-build-tags
                 datastore
                 uuid)))))

  (let ((build-ids
         (build-coordinator-fetch-agent-allocation-plan coordinator
                                                        agent-id)))
    (filter-map
     (lambda (build-id)
       (if filter?
           (match (datastore-fetch-build-to-allocate datastore build-id)
             (#(uuid derivation_id derivation_name derived_priority)
              (let ((build-details (datastore-find-build datastore uuid)))
                (build-data uuid
                            derivation_name
                            derived_priority
                            build-details)))
             (#f #f))
           (let ((build-details (datastore-find-build datastore build-id))
                 (unprocessed-builds-entry
                  (datastore-find-unprocessed-build-entry
                   datastore
                   build-id)))
             (build-data build-id
                         (assq-ref build-details 'derivation-name)
                         (assq-ref unprocessed-builds-entry
                                   'derived-priority)
                         build-details))))
     (if limit
         (take* build-ids limit)
         build-ids))))

(define (spawn-fiber-to-watch-for-deferred-builds coordinator)
  (spawn-fiber
   (lambda ()
     (sleep 10)
     (while #t
       (with-exception-handler
           (lambda (exn)
             (simple-format (current-error-port)
                            "exception when watching for deferred builds: ~A\n"
                            exn))
         (lambda ()
           (let ((first-deferred-build
                  (datastore-find-deferred-build
                   (build-coordinator-datastore coordinator)
                   (lambda (build-details)
                     (build-coordinator-build-in-allocation-plan?
                      coordinator
                      (assq-ref build-details 'uuid))))))
             (if (and first-deferred-build
                      (time<=? (date->time-utc
                                (assq-ref first-deferred-build 'deferred-until))
                               (current-time)))
                 (begin
                   (simple-format #t "guix-build-coordinator: triggering build allocation for deferred build: ~A\n" (assq-ref first-deferred-build 'uuid))
                   (trigger-build-allocation coordinator)
                   (sleep 10))
                 (sleep 60))))
         #:unwind? #t)))
   #:parallel? #t))


(define (spawn-fiber-to-automatically-clear-setup-failures coordinator)
  (spawn-fiber
   (lambda ()
     (while #t
       (with-exception-handler
           (lambda (exn)
             (simple-format
              (current-error-port)
              "exception when automatically clearing setup-failures: ~A\n"
              exn))
         (lambda ()
           (sleep (* 60 20))
           (datastore-clear-setup-failures
            (build-coordinator-datastore coordinator)
            #:failure-reason "conflict_with_current_build")
           (trigger-build-allocation coordinator)
           (log-msg (build-coordinator-logger coordinator)
                    'INFO
                    "cleared conflict_with_current_build setup failures"))
         #:unwind? #t)))
   #:parallel? #t))

(define (start-hook-processing-threads build-coordinator parallel-hooks)
  (define datastore
    (build-coordinator-datastore build-coordinator))

  (define success-counter-metric
    (make-counter-metric
     (build-coordinator-metrics-registry build-coordinator)
     "hook_success_total"
     #:labels '(event)))

  (define failure-counter-metric
    (make-counter-metric
     (build-coordinator-metrics-registry build-coordinator)
     "hook_failure_total"
     #:labels '(event)))

  (define process-events-thread-pool-thread-total-metric
    (make-gauge-metric
     (build-coordinator-metrics-registry build-coordinator)
     "hook_thread_pool_thread_total"
     #:labels '(event)))

  (define process-events-thread-pool-used-thread-total-metric
    (make-gauge-metric
     (build-coordinator-metrics-registry build-coordinator)
     "hook_thread_pool_used_thread_total"
     #:labels '(event)))

  (define (process-event id event arguments handler)
    (log-msg (build-coordinator-logger build-coordinator)
             'DEBUG
             "running " event " handler (id: " id
             ", arguments: " arguments ")")
    (and
     (with-exception-handler
         (lambda (exn)
           (metric-increment failure-counter-metric
                             #:label-values
                             `((event . ,event)))
           (sleep 10)
           #f)
       (lambda ()
         (call-with-duration-metric
          (build-coordinator-metrics-registry build-coordinator)
          "hook_duration_seconds"
          (lambda ()
            (with-exception-handler
                (lambda (exn)
                  (let* ((stack
                          (match (fluid-ref %stacks)
                            ((stack-tag . prompt-tag)
                             (make-stack #t
                                         0 prompt-tag
                                         0 (and prompt-tag 1)))))
                         (backtrace
                          (call-with-output-string
                            (lambda (port)
                              (print-frames (stack->vector stack)
                                            port
                                            #:count (stack-length stack))
                              (print-exception
                               port
                               (stack-ref stack 4)
                               '%exception
                               (list exn))))))
                    (log-msg (build-coordinator-logger build-coordinator)
                             'ERROR
                             "error running " event " (" id ") hook\n"
                             backtrace))
                  (raise-exception exn))
              (lambda ()
                (start-stack
                 #t
                 (apply handler build-coordinator arguments)))))
          #:labels '(event)
          #:label-values `((event . ,event)))
         #t)
       #:unwind? #t)
     (begin
       (log-msg (build-coordinator-logger build-coordinator)
                'DEBUG
                event " (" id ") handler finished")
       (datastore-delete-unprocessed-hook-event datastore id)

       ;; If this is the hook for a successful build, once the hook
       ;; completed successfully, delete the nar files for this build.
       (when (eq? 'build-success event)
         (match arguments
           ((build-id)
            (let ((data-location (build-data-location build-id)))
              (when (file-exists? data-location)
                (delete-file-recursively data-location))))))
       (metric-increment success-counter-metric
                         #:label-values
                         `((event . ,event))))))

  (define (single-thread-process-events event-name handler)
    (let ((mtx     (make-mutex))
          (condvar (make-condition-variable)))
      (call-with-default-io-waiters
       (lambda ()
         (call-with-new-thread
          (lambda ()
            (catch 'system-error
              (lambda ()
                (set-thread-name
                 (symbol->string event-name)))
              (const #t))

            (lock-mutex mtx)
            (while #t
              (with-exception-handler
                  (lambda (exn)
                    (sleep 10))
                (lambda ()
                  (with-exception-handler
                      (lambda (exn)
                        (log-msg
                         (build-coordinator-logger build-coordinator)
                         'CRITICAL
                         "error in " event-name " hook processing thread")
                        (print-backtrace-and-exception/knots exn)
                        (raise-exception exn))
                    (lambda ()
                      (while #t
                        (match (datastore-list-unprocessed-hook-events datastore event-name 1)
                          (()
                           (wait-condition-variable condvar mtx))
                          (((id arguments))
                           (process-event id event-name arguments handler)))))))
                #:unwind? #t))))))
      condvar))

  (define (thread-pool-process-events event-name handler thread-count)
    (let ((thread-pool
           (make-thread-pool
            thread-count
            #:name (simple-format #f "~A" event-name)))
          (reusable-condition
           (make-reusable-condition))
          (coordination-channel
           (make-channel)))

      (metric-set process-events-thread-pool-thread-total-metric
                  thread-count
                  #:label-values `((event . ,event-name)))

      (spawn-fiber
       (lambda ()
         (let loop ((running-ids '()))
           (metric-set process-events-thread-pool-used-thread-total-metric
                       (vector-count
                        (lambda (_ proc)
                          (->bool proc))
                        (thread-pool-proc-vector thread-pool))
                       #:label-values `((event . ,event-name)))
           (match (get-message coordination-channel)
             (('process id)
              (if (member id running-ids)
                  ;; Ignore already running jobs
                  (loop running-ids)
                  (begin
                    (spawn-fiber
                     (lambda ()
                       (log-msg (build-coordinator-logger build-coordinator)
                                'DEBUG
                                "spawned fiber to process " event-name " event ("
                                id ")")
                       (match (datastore-find-unprocessed-hook-event
                               datastore
                               id)
                         ((db-event-name arguments)
                          (if (eq? event-name
                                   db-event-name)
                              (begin
                                (call-with-thread
                                 thread-pool
                                 (lambda ()
                                   (process-event id event-name arguments handler)))
                                (log-msg
                                 (build-coordinator-logger build-coordinator)
                                 'DEBUG
                                 "thread finished " event-name " event ("
                                 id ", " arguments ")"))
                              ;; SQLite reusing id's can lead to events ending
                              ;; up here when they should be processed
                              ;; elsewhere
                              (log-msg
                               (build-coordinator-logger build-coordinator)
                               'DEBUG
                               "skipping processing event (id: " id "), wanted "
                               event-name ", got " db-event-name)))
                         (#f
                          (log-msg
                           (build-coordinator-logger build-coordinator)
                           'DEBUG
                           "skipping processing event (id: " id
                           "), missing database entry")))
                       (put-message coordination-channel
                                    (list 'finished id))))
                    (loop (cons id running-ids)))))
             (('finished id)
              (when (< (length running-ids)
                       (* 2 thread-count))
                (signal-reusable-condition! reusable-condition))
              (log-msg (build-coordinator-logger build-coordinator)
                       'DEBUG
                       event-name " removing " id " from running-ids")
              (loop (delete! id running-ids)))
             (('count-running reply)
              (let ((count (length running-ids)))
                (spawn-fiber
                 (lambda ()
                   (put-message reply count))))
              (loop running-ids))))))

      (spawn-fiber
       (lambda ()
         (while #t
           (let ((count
                  (let ((channel (make-channel)))
                    (put-message coordination-channel
                                 (list 'count-running channel))
                    (get-message channel))))
             (when (< count (* 2 thread-count))
               (log-msg (build-coordinator-logger build-coordinator)
                        'DEBUG "submitting batch of " event-name " hook events")
               (for-each
                (match-lambda
                  ((id _)
                   (put-message coordination-channel
                                (list 'process id))))
                (datastore-list-unprocessed-hook-events
                 datastore
                 event-name
                 (* 20 thread-count)))))
           (reusable-condition-wait reusable-condition
                                    #:timeout 60))))

      reusable-condition))

  (map
   (match-lambda
     ((event-name . handler)
      (cons event-name
            (or (and=>
                 (assq-ref parallel-hooks event-name)
                 (lambda (thread-count)
                   (thread-pool-process-events event-name
                                               handler
                                               thread-count)))
                (single-thread-process-events event-name
                                              handler)))))
   (build-coordinator-hooks build-coordinator)))

(define (fetch-builds build-coordinator agent systems max-builds)
  (define datastore
    (build-coordinator-datastore build-coordinator))
  (define logger
    (build-coordinator-logger build-coordinator))

  (define (fetch-build-to-allocate build-id)
    (match (datastore-fetch-build-to-allocate datastore build-id)
      (#f
       (log-msg logger
                'DEBUG
                agent ": ignoring " build-id)
       #f)
      (#(uuid derivation-id derivation-name derived_priority)
       (if (datastore-check-if-derivation-conflicts?
            datastore
            agent
            derivation-id)
           (begin
             (log-msg logger
                      'DEBUG
                      agent ": " uuid " conflicts with allocated build")
             #f)
           (begin
             (log-msg logger
                      'DEBUG
                      agent ": " uuid " selected")

             `((uuid . ,uuid)
               (derivation_name . ,derivation-name)
               (derived_priority . ,derived_priority)))))))

  (define (allocate-several-builds all-planned-builds count)
    (let loop ((builds '())
               (planned-builds all-planned-builds))
      (if (or (= (length builds) count)
              (null? planned-builds))
          builds
          (let* ((build-id (car planned-builds))
                 (build-details
                  (fetch-build-to-allocate build-id)))
            (if build-details
                (begin
                  (datastore-insert-to-allocated-builds
                   datastore
                   agent
                   build-id)

                  (loop (cons `(,@build-details
                                (submit_outputs . null))
                              builds)
                        (cdr planned-builds)))
                (loop builds
                      (cdr planned-builds)))))))

  (define build-submit-outputs-hook
    (assq-ref (build-coordinator-hooks build-coordinator)
              'build-submit-outputs))

  (define (get-builds)
    (let ((all-planned-builds
           (build-coordinator-fetch-agent-allocation-plan build-coordinator
                                                          agent)))
      (datastore-call-with-transaction
       datastore
       (lambda _
         (let* ((initially-allocated-builds
                 (datastore-list-agent-builds datastore agent))
                (start-count
                 (length initially-allocated-builds))
                (target-count max-builds))
           (if (< start-count target-count)
               (let ((new-builds
                      (allocate-several-builds all-planned-builds
                                               (- target-count start-count))))
                 (if (null? new-builds)
                     (values initially-allocated-builds
                             new-builds)
                     (values (append initially-allocated-builds
                                     new-builds)
                             new-builds)))
               (values initially-allocated-builds
                       '()))))
       #:duration-metric-name "allocate_builds_to_agent"
       #:duration-metric-buckets %command-duration-histogram-buckets)))

  (define (send-agent-builds-allocated-event builds)
    (build-coordinator-send-event
     build-coordinator
     "agent-builds-allocated"
     `((agent_id . ,agent)
       (builds   . ,(list->vector
                     (map
                      (lambda (build)
                        `(,@build
                          (tags
                           . ,(list->vector
                               (map
                                (match-lambda
                                  ((key . value)
                                   `((key   . ,key)
                                     (value . ,value))))
                                (vector->list
                                 (datastore-fetch-build-tags
                                  datastore
                                  (assq-ref build 'uuid))))))))
                      builds))))))

  (define (submit-outputs? build)
    (with-exception-handler
        (lambda (exn)
          (log-msg (build-coordinator-logger build-coordinator)
                   'CRITICAL
                   "build-submit-outputs hook raised exception")
          (print-backtrace-and-exception/knots exn)
          (raise-exception exn))
      (lambda ()
        (let ((hook-result
               (call-with-delay-logging
                (lambda ()
                  (build-submit-outputs-hook
                   build-coordinator
                   (assq-ref build 'uuid))))))
          (if (boolean? hook-result)
              hook-result
              (begin
                (log-msg
                 (build-coordinator-logger build-coordinator)
                 'CRITICAL
                 "build-submit-outputs hook returned non boolean: "
                 hook-result)
                #t))))))

  (call-with-duration-metric
   (build-coordinator-metrics-registry build-coordinator)
   "coordinator_fetch_builds_duration_seconds"
   (lambda ()
     (call-with-delay-logging
      (lambda ()
        (let ((update-made (datastore-update-agent-requested-systems
                            (build-coordinator-datastore build-coordinator)
                            agent
                            systems)))
          (when update-made
            (trigger-build-allocation build-coordinator)))

        (let ((builds
               new-builds
               (if (= 0
                      (build-coordinator-count-allocation-plan-builds
                       build-coordinator
                       agent))
                   (values
                    (datastore-list-agent-builds datastore agent)
                    '())
                   (get-builds))))

          (when (not (null? new-builds))
            (send-agent-builds-allocated-event builds)

            (spawn-fiber
             (lambda ()
               (for-each
                (lambda (build-details)
                  (build-coordinator-remove-build-from-allocation-plan
                   build-coordinator
                   (assq-ref build-details 'uuid)))
                new-builds))))

          (map
           (lambda (build)
             (if (eq? 'null (assq-ref build 'submit_outputs))
                 (let ((submit-outputs? (submit-outputs? build)))
                   (datastore-update-allocated-build-submit-outputs
                    (build-coordinator-datastore build-coordinator)
                    (assq-ref build 'uuid)
                    submit-outputs?)

                   `(,@(alist-delete 'submit_outputs build)
                     (submit_outputs . ,submit-outputs?)))
                 build))
           builds)))))))

(define (agent-details build-coordinator agent-id)
  (define datastore
    (build-coordinator-datastore build-coordinator))

  (let ((agent (datastore-find-agent datastore agent-id))
        (allocated-builds (datastore-list-agent-builds datastore agent-id)))

    `(,@agent                           ; description
      (builds . ,(list->vector allocated-builds)))))

(define (build-data-location build-id )
  (string-append (%config 'builds-dir) "/"
                 build-id))

(define (build-output-file-location datastore build-id output-name)
  (let ((output (datastore-find-build-output datastore build-id output-name)))
    (string-append (build-data-location build-id)
                   "/outputs/" output-name "/"
                   (basename output)
                   ".nar.lz")))

(define (build-log-file-directory build-id)
  (string-append (%config 'build-logs-dir) "/"
                 build-id))

(define (build-log-file-destination build-id format)
  (string-append (build-log-file-directory build-id) "/"
                 (cond
                  ((string=? format "bzip2") "log.bz2")
                  ((string=? format "gzip")  "log.gz")
                  (else
                   (error "unknown log format" format)))))

(define (build-log-file-location build-id)
  (let* ((directory
          (build-log-file-directory build-id))
         (potential-files
          (scandir directory
                   (lambda (file)
                     (and (not (member file '("." "..")))
                          (not (string-suffix? ".tmp" file)))))))
    (match potential-files
      ((file) (string-append directory "/" file))
      (() #f)
      (#f #f)                           ; directory doesn't exist
      (files (error
              (simple-format #f "found multiple files for ~A: ~A"
                             build-id files))))))

(define (handle-build-result build-coordinator
                             agent-id build-id result-json)
  (define datastore
    (build-coordinator-datastore build-coordinator))

  (call-with-duration-metric
   (build-coordinator-metrics-registry build-coordinator)
   "coordinator_handle_build_result_duration_seconds"
   (lambda ()
     (let* ((result (assoc-ref result-json "result"))
            (success? (string=? result "success")))
       (let ((build-details (datastore-find-build datastore build-id)))
         (when (assq-ref build-details 'processed)
           (raise-exception
            (make-agent-error 'build_already_processed)))

         (when success?
           (unless (build-log-file-location build-id)
             (raise-exception
              (make-agent-error 'missing_build_log_file)))

           (let ((outputs (vector->list
                           (assoc-ref result-json "outputs"))))
             (for-each
              (lambda (output)
                (let* ((output-name
                        (assq-ref output 'name))
                       (output-location
                        (build-output-file-location datastore build-id
                                                    output-name))
                       (hash-file
                        (string-append output-location ".hash")))

                  (unless (and (file-exists? hash-file)
                               (file-exists? output-location))
                    (raise-exception
                     (make-agent-error
                      `((missing_output . ,output-name)))))

                  (let ((hash (call-with-input-file hash-file read-line))
                        (expected-hash
                         (assoc-ref
                          (find (lambda (output-details)
                                  (string=? (assoc-ref output-details "name")
                                            output-name))
                                outputs)
                          "hash")))

                    (unless (and (string? hash) ; it can be eof
                                 (string=? hash expected-hash))
                      (delete-file output-location)
                      (delete-file hash-file)

                      (log-msg (build-coordinator-logger build-coordinator)
                               'WARN
                               build-id ": hash mismatch for output: " output-name)

                      (raise-exception
                       (make-agent-error
                        `((missing_output . ,output-name))))))))
              ;; TODO This requires that agents only submit outputs that are
              ;; considered unbuilt. This matches up with the criteria in
              ;; fetch-builds for telling agents whether to submit outputs.
              ;;
              ;; I'm hoping this will be useful, but I'm not sure how elegant
              ;; this approach is.
              (datastore-list-unbuilt-derivation-outputs
               datastore
               (assq-ref build-details 'derivation-name))))))

       (let ((exception
              (datastore-call-with-transaction
               datastore
               (lambda _
                 (let ((build-details (datastore-find-build datastore build-id)))
                   (cond
                    ((assq-ref build-details 'processed)
                     (make-agent-error 'build_already_processed))
                    ((assq-ref build-details 'canceled)
                     (datastore-remove-build-allocation datastore
                                                        build-id agent-id)

                     (make-agent-error
                      'cannot_store_result_for_canceled_build))
                    (else
                     (datastore-insert-build-result datastore
                                                    build-id
                                                    agent-id
                                                    (if success?
                                                        "success"
                                                        "failure")
                                                    #f) ; failure-reason TODO
                     (datastore-remove-build-allocation datastore
                                                        build-id agent-id)
                     (datastore-mark-build-as-processed
                      datastore
                      build-id
                      ;; TODO Check what the value of this is
                      (assoc-ref result-json "end_time"))

                     (datastore-insert-unprocessed-hook-event
                      datastore
                      (if (string=? result "success")
                          "build-success"
                          "build-failure")
                      (list build-id))

                     (when success?
                       (datastore-insert-background-job
                        datastore
                        'build-success
                        (list build-id))
                       (datastore-delete-relevant-outputs-from-unbuilt-outputs
                        datastore
                        build-id)
                       (datastore-store-output-metadata
                        datastore
                        build-id
                        (vector->list
                         (assoc-ref result-json "outputs"))))

                     #f))))
               #:duration-metric-name "store_build_result"
               #:duration-metric-buckets %command-duration-histogram-buckets)))
         (when exception
           ;; Raise the exception here to avoid aborting the transaction
           (raise-exception exception)))
       (log-msg (build-coordinator-logger build-coordinator)
                'INFO
                build-id ": processed result: " result)

       (build-coordinator-prompt-hook-processing-for-event
        build-coordinator
        (if success?
            'build-success
            'build-failure))

       (when success?
         (build-coordinator-trigger-background-job-processing
          build-coordinator
          'build-success))

       (build-coordinator-send-event
        build-coordinator
        (if success?
            'build-success
            'build-failure)
        `((build_id  . ,build-id)
          (agent_id  . ,agent-id)))

       (datastore-clear-setup-failures
        datastore
        #:build-uuid build-id)

       ;; Trigger build allocation, as the result of this build
       ;; could change the allocation
       (trigger-build-allocation build-coordinator)

       #t))
   #:buckets %command-duration-histogram-buckets))

(define (handle-build-start-report build-coordinator
                                   agent-id
                                   build-id)
  (define datastore
    (build-coordinator-datastore build-coordinator))

  (call-with-duration-metric
   (build-coordinator-metrics-registry build-coordinator)
   "coordinator_handle_build_start_report_duration_seconds"
   (lambda ()
     (datastore-call-with-transaction
      datastore
      (lambda _
        (let ((build-started-id
               (datastore-store-build-start
                datastore
                build-id
                agent-id)))
          (datastore-insert-unprocessed-hook-event
           datastore
           "build-started"
           (list build-started-id)))))

     (build-coordinator-prompt-hook-processing-for-event build-coordinator
                                                         'build-started)

     (build-coordinator-send-event
      build-coordinator
      'build-started
      `((build_id  . ,build-id)
        (agent_id  . ,agent-id))))
   #:buckets  %command-duration-histogram-buckets))

(define (handle-setup-failure-report build-coordinator
                                     agent-id build-id report-json)
  (define datastore
    (build-coordinator-datastore build-coordinator))

  (let ((failure-reason (assoc-ref report-json "failure_reason")))
    (if (string=? failure-reason "missing_inputs")
        ;; For missing inputs, we need to store the inputs that were missing,
        ;; so that has a special function
        (let ((missing-inputs
               (vector->list (assoc-ref report-json "missing_inputs"))))
          (datastore-store-setup-failure/missing-inputs datastore
                                                        build-id
                                                        agent-id
                                                        missing-inputs)
          (build-coordinator-prompt-hook-processing-for-event
           build-coordinator
           'build-missing-inputs))

        (datastore-store-setup-failure datastore
                                       build-id
                                       agent-id
                                       failure-reason)))

  (build-coordinator-send-event
   build-coordinator
   'build-setup-failure
   `((build_id  . ,build-id)
     (agent_id  . ,agent-id)
     (report    . ,report-json)))

  ;; Trigger build allocation, so that the allocator can handle this setup
  ;; failure
  (trigger-build-allocation build-coordinator))

(define (build-coordinator-trigger-background-job-processing
         build-coordinator
         type)
  (let ((condition
         (assq-ref (build-coordinator-background-job-conditions
                    build-coordinator)
                   type)))
    (unless condition
      (error
       (simple-format #f "unknown condition ~A" type)))
    (signal-reusable-condition! condition)))

(define (start-background-job-processing-fibers build-coordinator)
  (define %background-job-duration-histogram-buckets
    (list 0.1 0.25 0.5 1 2.5 5 10 15 30 45 60 120 240 (inf)))

  (define* (start-job-fibers type proc #:key (parallelism 1))
    (let ((coordination-channel
           (make-channel))
          (condition
           (make-reusable-condition))
          (process-in-fiber
           (fiberize
            (lambda args
              (call-with-duration-metric
               (build-coordinator-metrics-registry build-coordinator)
               "coordinator_background_job_duration_seconds"
               (lambda ()
                 (call-with-delay-logging proc #:args args))
               #:labels '(name)
               #:label-values `((name . ,type))
               #:buckets %background-job-duration-histogram-buckets))
            #:parallelism parallelism))
          (job-exception-counter-metric
           (make-counter-metric
            (build-coordinator-metrics-registry build-coordinator)
            "coordinator_background_job_failures_total"
            #:labels '(name))))

      (define (process id . args)
        (spawn-fiber
         (lambda ()
           (let loop ((retry 0))
             (log-msg (build-coordinator-logger build-coordinator)
                      'DEBUG
                      "processing " type " background job (id: "
                      id ", args: " args ", retry: " retry ")")
             (let ((success?
                    (with-exception-handler
                        (lambda (exn)
                          (log-msg (build-coordinator-logger build-coordinator)
                                   'WARN
                                   type " background job error (id: "
                                   id "): " exn)
                          #f)
                      (lambda ()
                        (apply process-in-fiber args)
                        #t)
                      #:unwind? #t)))

               (if success?
                   (put-message coordination-channel
                                (list 'job-finished id))
                   (begin
                     (metric-increment job-exception-counter-metric
                                       #:label-values `((name . ,type)))
                     (sleep 30)
                     (loop (+ 1 retry)))))))))

      (spawn-fiber
       (lambda ()
         (while #t
           (put-message coordination-channel
                        (list 'fetch-jobs))

           (reusable-condition-wait condition
                                    #:timeout 30))))

      (spawn-fiber
       (lambda ()
         (let loop ((running-job-ids '()))
           (match (get-message coordination-channel)
             (('fetch-jobs)
              (let* ((jobs
                      (datastore-select-background-jobs
                       (build-coordinator-datastore build-coordinator)
                       type
                       #:limit (* 2 parallelism)))
                     (job-ids (map (lambda (job)
                                     (assq-ref job 'id))
                                   jobs))
                     (new-ids
                      (lset-difference = job-ids running-job-ids))
                     (jobs-to-start
                      (take new-ids
                            (min
                             (- parallelism
                                (length running-job-ids))
                             (length new-ids)))))
                (for-each (lambda (job)
                            (apply process
                                   (assq-ref job 'id)
                                   (assq-ref job 'args)))
                          (filter
                           (lambda (job-details)
                             (member (assq-ref job-details 'id)
                                     jobs-to-start))
                           jobs))
                (loop (append running-job-ids
                              jobs-to-start))))
             (('job-finished id)
              (datastore-delete-background-job
               (build-coordinator-datastore build-coordinator)
               id)

              ;; Maybe not very efficient, but should work
              (signal-reusable-condition! condition)
              (log-msg (build-coordinator-logger build-coordinator)
                       'DEBUG type
                       " background job " id
                       " finished successfully")
              (loop (delete id running-job-ids)))))))

      condition))

  `((build-success . ,(start-job-fibers
                       'build-success
                       (lambda (build-id)
                         (datastore-update-unprocessed-builds-for-build-success
                          (build-coordinator-datastore build-coordinator)
                          build-id))
                       #:parallelism 24))))

(define (build-coordinator-check-and-correct-unprocessed-builds-all-inputs-built
         build-coordinator)
  (datastore-check-and-correct-unprocessed-builds-all-inputs-built
   (build-coordinator-datastore build-coordinator)
   #:progress-reporter progress-reporter/bar))

(define* (port-hash* algorithm port
                     #:key (reporter progress-reporter/silent))
  (let ((out get (open-hash-port algorithm)))
    (dump-port* port out #:reporter reporter)
    (close-port out)
    (get)))

(define* (progress-reporter/hash size callback
                                 #:key (progress-interval
                                        (make-time time-duration 0 10)))
  (define total 0)

  (progress-reporter
   (start (lambda ()
            (set! total 0)
            (callback 0)))
   (report (let ((report (rate-limited callback progress-interval)))
             (lambda (transferred)
               (set! total transferred)
               (report transferred))))
   (stop (lambda ()
           (let ((size (or size total)))
             (callback size))))))

(define-record-type <hash-progress>
  (make-hash-progress build-uuid file size bytes-hashed)
  hash-progress?
  (build-uuid    hash-progress-build-uuid)
  (file          hash-progress-file)
  (size          hash-progress-size)
  (bytes-hashed  hash-progress-bytes-hashed
                 set-hash-progress-bytes-hashed!))

(define (make-output-hash-channel build-coordinator)
  (define logger
    (build-coordinator-logger build-coordinator))

  (define error-computing-hash-metric
    (make-counter-metric
     (build-coordinator-metrics-registry build-coordinator)
     "output_hash_error_total"))

  (define (compute-hash-of-uploaded-output channel filename output-filename)
     (with-exception-handler
         (lambda (exn)
           (log-msg
            logger
            'WARN
            "error computing hash: " exn)

           (metric-increment error-computing-hash-metric)

           (when (file-exists? filename)
             (let ((md5-hash
                    (bytevector->base16-string
                     (file-hash (hash-algorithm md5) filename)))
                   (file-bytes
                    (stat:size (stat filename))))
               ;; I've seen exceptions happen here from lzip, so try
               ;; deleting the tmp file so that it's re-uploaded.
               (log-msg logger 'WARN "deleting " filename)
               (delete-file filename)

               (raise-exception
                (make-exception
                 exn
                 (make-exception-with-irritants
                  `((file-bytes . ,file-bytes)
                    (md5-hash   . ,md5-hash)))))))

           exn)
       (lambda ()
         (let ((hash
                (bytevector->nix-base32-string
                 (call-with-input-file filename
                   (lambda (compressed-port)
                     (call-with-lzip-input-port
                         compressed-port
                       (lambda (port)
                         (port-hash* (hash-algorithm sha256)
                                     port
                                     #:reporter
                                     (progress-reporter/hash
                                      (stat:size (stat filename))
                                      (lambda (processed-bytes)
                                        (put-message
                                         channel
                                         `(update ,filename ,processed-bytes))))))))
                   #:binary #t))))

           (log-msg
            logger
            'DEBUG
            "computed the hash of " filename ", renaming")

           (call-with-output-file (string-append output-filename ".hash")
             (lambda (port)
               (simple-format port "~A\n" hash)))

           (rename-file filename
                        output-filename)
           (fsync-directory (dirname output-filename))

           hash))
       #:unwind? #t))

  (let ((channel (make-channel))
        (update-channels-by-filename
         (make-hash-table))
        (hash-progress-by-filename
         (make-hash-table)))
    (define display-info
      (rate-limited
       (lambda ()
         (log-msg logger 'DEBUG "currently hashing "
                  (hash-count (const #t)
                              hash-progress-by-filename)
                  " files")
         (hash-for-each
          (lambda (filename progress)
            (match progress
              (($ <hash-progress> build-uuid filename size
                                  bytes-hashed)
               (log-msg logger 'DEBUG build-uuid ": hashing " filename
                        (if (= size bytes-hashed)
                            " finished"
                            "")
                        (format
                         #f
                         " ~2,2f/~2,2fMB"
                         (/ bytes-hashed 1000000)
                         (/ size 1000000))))))
          hash-progress-by-filename))
       (make-time time-duration 0 30)))

    (spawn-fiber
     (lambda ()
       (while #t
         (with-exception-handler
             (lambda (exn)
               (log-msg logger 'ERROR "exception in output hash thread: " exn))
           (lambda ()
             (display-info)

             (match (get-message channel)
               (('request build-uuid filename output-filename update-channel)
                (or (and=>
                     (hash-ref update-channels-by-filename
                               filename)
                     (lambda (existing-channels)
                       (log-msg logger 'DEBUG build-uuid
                                ": adding channel to list for " filename)
                       (hash-set! update-channels-by-filename
                                  filename
                                  (cons update-channel
                                        existing-channels))))
                    (begin
                      (log-msg logger 'DEBUG build-uuid
                               ": starting thread to compute hash for " filename)
                      (let ((size
                             ;; This call could fail
                             (stat:size (stat filename))))
                        (hash-set! hash-progress-by-filename
                                   filename
                                   (make-hash-progress
                                    build-uuid
                                    filename
                                    size
                                    0))

                        (hash-set! update-channels-by-filename
                                   filename
                                   (list update-channel)))

                      (call-with-default-io-waiters
                       (lambda ()
                         (call-with-new-thread
                          (lambda ()
                            (catch 'system-error
                              (lambda ()
                                (set-thread-name "compute hash"))
                              (const #t))

                            (with-exception-handler
                                (lambda (exn)
                                  (put-message channel
                                               (list 'result
                                                     filename
                                                     exn)))
                              (lambda ()
                                (set-thread-name "hash output")
                                (log-msg logger 'DEBUG build-uuid
                                         ": computing hash of " filename)

                                (put-message
                                 channel
                                 (list 'result
                                       filename
                                       (compute-hash-of-uploaded-output channel
                                                                        filename
                                                                        output-filename))))
                              #:unwind? #t))))))))
               (('update filename bytes-processed)
                (set-hash-progress-bytes-hashed!
                 (hash-ref hash-progress-by-filename filename)
                 bytes-processed)
                (for-each
                 (lambda (update-channel)
                   (spawn-fiber
                    (lambda ()
                      (put-message update-channel bytes-processed))))
                 (hash-ref update-channels-by-filename filename)))
               (('result filename result)
                (for-each
                 (lambda (update-channel)
                   (spawn-fiber
                    (lambda ()
                      (put-message update-channel (list 'result result)))))
                 (hash-ref update-channels-by-filename filename))

                (hash-remove! update-channels-by-filename filename)
                (hash-remove! hash-progress-by-filename filename))))
           #:unwind? #t))))
    channel))

(define (start-computing-output-hash-via-channel output-hash-channel
                                                 build-uuid
                                                 tmp-output-file-name
                                                 output-file-name)
  (let ((channel (make-channel)))
    (put-message
     output-hash-channel
     (list 'request
           build-uuid
           tmp-output-file-name
           output-file-name
           channel))

    channel))

(define (call-with-utility-thread build-coordinator thunk)
  (call-with-thread
   (build-coordinator-utility-thread-pool build-coordinator)
   thunk))
