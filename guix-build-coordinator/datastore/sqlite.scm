(define-module (guix-build-coordinator datastore sqlite)
  #:use-module (oop goops)
  #:use-module (srfi srfi-1)
  #:use-module (srfi srfi-19)
  #:use-module (srfi srfi-43)
  #:use-module (srfi srfi-71)
  #:use-module (ice-9 match)
  #:use-module (ice-9 format)
  #:use-module (ice-9 threads)
  #:use-module (ice-9 exceptions)
  #:use-module (sqlite3)
  #:use-module (fibers)
  #:use-module (knots parallelism)
  #:use-module (knots thread-pool)
  #:use-module (prometheus)
  #:use-module (guix base16)
  #:use-module (guix progress)
  #:use-module (guix derivations)
  #:use-module (guix-build-coordinator utils)
  #:use-module (guix-build-coordinator utils fibers)
  #:use-module (guix-build-coordinator config)
  #:use-module (guix-build-coordinator datastore abstract)
  #:export (sqlite-datastore
            datastore-optimize
            datastore-spawn-fibers
            datastore-initialise-metrics!
            datastore-update-metrics!
            datastore-update
            datastore-excessive-write-delays?
            make-transaction-rollback-exception
            datastore-call-with-transaction
            datastore-select-derivation-outputs
            datastore-store-derivation
            datastore-build-exists-for-derivation-outputs?
            datastore-build-required-by-another?
            datastore-list-related-derivations-with-no-build-for-outputs
            datastore-list-failed-builds-with-blocking-count
            datastore-list-builds-for-derivation-recursive-inputs
            datastore-insert-build
            datastore-cancel-build
            datastore-update-unprocessed-builds-with-lower-derived-priorities
            datastore-update-build-priority
            datastore-count-builds
            datastore-for-each-build
            datastore-find-build
            datastore-fold-builds
            datastore-find-unprocessed-build-entry
            datastore-insert-build-tags
            datastore-fetch-build-tags
            datastore-find-build-result
            datastore-find-build-derivation-system
            datastore-count-builds-for-derivation
            datastore-count-build-results
            datastore-insert-build-result
            datastore-update-unprocessed-builds-for-build-success
            datastore-remove-build-allocation
            datastore-mark-build-as-processed
            datastore-delete-relevant-outputs-from-unbuilt-outputs
            datastore-store-output-metadata
            datastore-list-unbuilt-derivation-outputs
            datastore-list-build-outputs
            datastore-new-agent
            datastore-list-agents
            datastore-set-agent-active
            datastore-find-agent
            datastore-find-agent-by-name
            datastore-insert-dynamic-auth-token
            datastore-dynamic-auth-token-exists?
            datastore-fetch-agent-tags
            datastore-store-build-start
            datastore-find-build-start
            datastore-find-build-starts
            datastore-count-setup-failures
            datastore-list-setup-failures-for-build
            datastore-fetch-setup-failures
            datastore-clear-setup-failures
            datastore-store-setup-failure
            datastore-store-setup-failure/missing-inputs
            datastore-list-setup-failure-missing-inputs
            datastore-find-derivation
            datastore-find-derivation-system
            datastore-find-derivation-inputs
            datastore-find-recursive-derivation-input-outputs
            datastore-find-derivation-for-output
            datastore-find-derivation-outputs
            datastore-find-derivation-output-details
            datastore-list-builds-for-output
            datastore-list-builds-for-output-and-system
            datastore-new-agent-password
            datastore-agent-password-exists?
            datastore-agent-list-passwords
            datastore-replace-agent-tags
            datastore-list-processed-builds
            datastore-list-unprocessed-builds
            datastore-unprocessed-builds-stats
            datastore-find-deferred-build
            datastore-fetch-prioritised-unprocessed-builds
            datastore-insert-unprocessed-hook-event
            datastore-count-unprocessed-hook-events
            datastore-list-unprocessed-hook-events
            datastore-find-unprocessed-hook-event
            datastore-unprocessed-hook-event-exists?
            datastore-delete-unprocessed-hook-event
            datastore-list-agent-builds
            datastore-agent-for-build
            datastore-replace-build-allocation-plan
            datastore-count-allocated-builds
            datastore-agent-requested-systems
            datastore-update-agent-requested-systems
            datastore-fetch-build-to-allocate
            datastore-check-if-derivation-conflicts?
            datastore-insert-to-allocated-builds
            datastore-update-allocated-build-submit-outputs
            datastore-insert-background-job
            datastore-delete-background-job
            datastore-select-background-jobs
            datastore-check-and-correct-unprocessed-builds-all-inputs-built
            datastore/read-derivation-from-file))

(define %transaction-duration-histogram-buckets
  (list 0.1 0.25 0.5 1 2.5 5 10 15 30 45 60 120 240 (inf)))

(define-class <sqlite-datastore> (<abstract-datastore>)
  database-file
  reader-thread-pool
  writer-thread-pool
  low-priority-writer-thread-channel
  default-priority-writer-thread-channel
  high-priority-writer-thread-channel
  writer-thread-channel-queue-stats
  metrics-registry)

(define* (sqlite-datastore database-uri
                           #:key
                           update-database?
                           metrics-registry
                           thread-pool-log-exception?)
  (define database-file
    (string-drop database-uri
                 (string-length "sqlite://")))

  (when update-database?
    (retry-on-error
     (lambda ()
       (run-sqitch database-file))
     #:times 2
     #:delay 5))

  (let ((db (db-open database-file)))
    (sqlite-exec db "PRAGMA journal_mode=WAL;")
    (sqlite-exec db "PRAGMA optimize;")
    (with-time-logging "truncating the WAL"
      (sqlite-exec db "PRAGMA wal_checkpoint(TRUNCATE);"))
    (sqlite-close db))

  (let ((datastore (make <sqlite-datastore>)))

    (slot-set! datastore 'database-file database-file)
    (slot-set! datastore 'metrics-registry metrics-registry)

    ;; Set this here as these threads are created early
    (fluid-set! %file-port-name-canonicalization 'none)

    (let ((writer-thread-pool
           (make-thread-pool
            ;; SQLite doesn't support parallel writes
            1
            #:thread-initializer
            (lambda ()
              (let ((db
                     (db-open database-file)))
                (sqlite-exec db "PRAGMA busy_timeout = 0;")
                (sqlite-exec db "PRAGMA synchronous = NORMAL;")
                (sqlite-exec db "PRAGMA temp_store = MEMORY;")
                (sqlite-exec db "PRAGMA foreign_keys = ON;")

                (list db)))
            #:name "ds write"
            #:thread-destructor
            (let ((writer-thread-destructor-counter
                   (make-gauge-metric metrics-registry
                                      "datastore_writer_thread_close_total")))
              (lambda (db)
                (db-optimize db
                             database-file
                             metrics-registry
                             #:maybe-truncate-wal? #f)

                (metric-increment writer-thread-destructor-counter)
                (sqlite-close db)))
            #:thread-lifetime 500
            #:expire-on-exception? #t

            #:delay-logger (let ((delay-metric
                                  (make-histogram-metric
                                   metrics-registry
                                   "datastore_write_delay_seconds"
                                   #:buckets
                                   %transaction-duration-histogram-buckets)))
                             (lambda (seconds-delayed proc)
                               (metric-observe delay-metric
                                               ;; TODO exact->inexact to work around
                                               ;; a bug in guile-prometheus where
                                               ;; the metric sum will output in the
                                               ;; exact form including the /q
                                               (exact->inexact seconds-delayed))
                               (log-delay "datastore write" seconds-delayed)
                               (when (> seconds-delayed 1)
                                 (format/safe
                                  (current-error-port)
                                  "warning: database write delayed by ~1,2f seconds~%"
                                  seconds-delayed))))
            #:duration-logger
            (lambda (duration proc)
              (when (> duration 10)
                (format/safe
                 (current-error-port)
                 "warning: database write took ~1,2f seconds (~a)~%"
                 duration
                 proc)))
            #:log-exception? thread-pool-log-exception?)))

      (slot-set! datastore
                 'writer-thread-pool
                 writer-thread-pool)
      ;; This is changed in datastore-spawn-fibers
      (slot-set! datastore
                 'low-priority-writer-thread-channel
                 (thread-pool-channel writer-thread-pool))
      (slot-set! datastore
                 'default-priority-writer-thread-channel
                 (thread-pool-channel writer-thread-pool))
      (slot-set! datastore
                 'high-priority-writer-thread-channel
                 (thread-pool-channel writer-thread-pool)))

    (let ((reader-thread-pool
           (make-thread-pool
            ;; Use a minimum of 8 and a maximum of 12 threads
            (min (max (* 2 (current-processor-count))
                      8)
                 64)
            #:thread-initializer
            (lambda ()
              (let ((db
                     (db-open database-file #:write? #f)))
                (sqlite-exec db "PRAGMA temp_store = MEMORY;")
                (sqlite-exec db "PRAGMA busy_timeout = 0;")
                (sqlite-exec db "PRAGMA cache_size = -16000;")

                (list db)))
            #:thread-destructor
            (let ((reader-thread-destructor-counter
                   (make-gauge-metric metrics-registry
                                      "datastore_reader_thread_close_total")))
              (lambda (db)
                (metric-increment reader-thread-destructor-counter)
                (sqlite-close db)))
            #:name "ds read"
            #:thread-lifetime 50000
            #:expire-on-exception? #t

            #:delay-logger (let ((delay-metric
                                  (make-histogram-metric
                                   metrics-registry
                                   "datastore_read_delay_seconds"
                                   #:buckets
                                   %transaction-duration-histogram-buckets)))
                             (lambda (seconds-delayed proc)
                               (metric-observe delay-metric
                                               ;; TODO exact->inexact to work around
                                               ;; a bug in guile-prometheus where
                                               ;; the metric sum will output in the
                                               ;; exact form including the /q
                                               (exact->inexact seconds-delayed))
                               (log-delay "datastore read" seconds-delayed)
                               (when (> seconds-delayed 1)
                                 (format/safe
                                  (current-error-port)
                                  "warning: database read delayed by ~1,2f seconds~%"
                                  seconds-delayed))))
            #:duration-logger
            (lambda (duration proc)
              (when (> duration 30)
                (format/safe
                 (current-error-port)
                 "warning: database read took ~1,2f seconds (~a)~%"
                 duration
                 proc)))
            #:log-exception? thread-pool-log-exception?)))

      (let ((metric (make-gauge-metric
                     metrics-registry
                     "datastore_reader_threads_total")))
        (metric-set metric
                    (vector-length
                     (thread-pool-proc-vector reader-thread-pool))))


      (slot-set! datastore
                 'reader-thread-pool
                 reader-thread-pool))

    datastore))

(define* (call-with-writer-thread
          datastore
          proc
          #:key priority duration-logger)
  (call-with-thread
   (slot-ref datastore 'writer-thread-pool)
   proc
   #:duration-logger duration-logger
   #:channel
   (slot-ref datastore
             (assq-ref
              '((high    . high-priority-writer-thread-channel)
                (default . default-priority-writer-thread-channel)
                (low     . low-priority-writer-thread-channel))
              (or priority 'default)))))

(define (sqlite-step-and-reset statement)
  (let ((val (sqlite-step statement)))
    (sqlite-reset statement)
    val))

(define* (db-optimize db db-filename metrics-registry
                      #:key (maybe-truncate-wal? #t))
  (define (wal-size)
    (let ((db-wal-filename
           (string-append db-filename "-wal")))

      (stat:size (stat db-wal-filename))))

  (define MiB (* (expt 2 20) 1.))
  (define wal-size-threshold
    (* 5 MiB))

  (define extreme-wal-size-threshold
    (* 60 MiB))

  (and
   (let ((checkpoint-duration-metric-name
          "datastore_wal_checkpoint_duration_seconds"))

     (if (and maybe-truncate-wal?
              (> (wal-size) wal-size-threshold))
         (call-with-duration-metric
          metrics-registry
          checkpoint-duration-metric-name
          (lambda ()
            (let* ((statement
                    (sqlite-prepare
                     db
                     "PRAGMA wal_checkpoint(TRUNCATE);"
                     #:cache? #t))
                   (result
                    (match (sqlite-step-and-reset statement)
                      (#(blocked? modified-page-count pages-moved-to-db)
                       (if (= blocked? 1)
                           (begin
                             (simple-format/safe
                              (current-error-port)
                              "warning: wal checkpoint blocked\n")
                             #f)
                           (begin
                             (simple-format/safe
                              (current-error-port)
                              "wal checkpoint completed (~A, ~A)\n"
                              modified-page-count
                              pages-moved-to-db)
                             #t))))))
              result)))
         #t))

   (call-with-duration-metric
    metrics-registry
    "datastore_optimize_duration_seconds"
    (lambda ()
      (sqlite-exec db
                   "
PRAGMA analysis_limit=1000;
PRAGMA optimize;")
      #t))))

(define-method (datastore-optimize
                (datastore <sqlite-datastore>))
  (call-with-writer-thread
   datastore
   (lambda (db)
     (db-optimize
      db
      (slot-ref datastore 'database-file)
      (slot-ref datastore 'metrics-registry)))))

(define-method (datastore-spawn-fibers
                (datastore <sqlite-datastore>))
  ;; Queue messages to the writer thread, so that they're handled in a first
  ;; come first served manor
  (let ((queues
         queue-stats
         (make-discrete-priority-queueing-channels
          (thread-pool-channel
           (slot-ref datastore 'writer-thread-pool))
          3)))
    (match queues
      ((high default low)
       (slot-set! datastore 'high-priority-writer-thread-channel high)
       (slot-set! datastore 'default-priority-writer-thread-channel default)
       (slot-set! datastore 'low-priority-writer-thread-channel low)))
    (slot-set! datastore
               'writer-thread-channel-queue-stats
               queue-stats))

  (spawn-fiber
   (lambda ()
     (while #t
       (sleep 20)
       (let ((procs
              (vector->list
               (thread-pool-proc-vector
                (slot-ref datastore 'reader-thread-pool)))))
         (when (every procedure? procs)
           (for-each
            (lambda (i proc)
              (simple-format/safe (current-error-port)
                                  "reader thread ~A running: ~A\n"
                                  i proc))
            (iota (length procs))
            procs))))))

  (spawn-fiber
   (lambda ()
     (while #t
       (sleep (* 60 10))                ; 10 minutes
       (with-exception-handler
           (lambda (exn)
             (simple-format/safe (current-error-port)
                                 "exception when performing WAL checkpoint: ~A\n"
                                 exn))
         (lambda ()
           (with-time-logging
               "performing regular database maintenance"
             (let loop ((result (datastore-optimize datastore))
                        (retry-count 0))
               (if result
                   #t
                   (if (< retry-count 6)
                       (begin
                         (sleep 10)
                         (loop (datastore-optimize datastore)
                               (+ 1 retry-count)))
                       (error "unable to perform WAL checkpoint"))))))
         #:unwind? #t)))
   #:parallel? #t))

(define-method (datastore-initialise-metrics!
                (datastore <sqlite-datastore>))
  (define registry
    (slot-ref datastore 'metrics-registry))

  (let ((setup-failures-total
         (make-gauge-metric registry
                            "setup_failures_total"
                            #:labels '(agent_id reason)))
        (background-jobs-inserted-total
         (make-counter-metric registry
                              "coordinator_background_job_inserted_total"
                              #:labels '(name))))

    (fibers-let ((setup-failure-counts
                  (with-time-logging "counting setup failures"
                    (datastore-count-setup-failures datastore)))
                 (background-job-counts
                  (with-time-logging "counting background jobs"
                    (datastore-count-background-jobs datastore))))

      (for-each (match-lambda
                  (((agent-id reason) . count)
                   (metric-set setup-failures-total
                               count
                               #:label-values
                               `((agent_id . ,agent-id)
                                 (reason   . ,reason)))))
                setup-failure-counts)

      (for-each (match-lambda
                  ((type . count)
                   (metric-increment background-jobs-inserted-total
                                     #:by count
                                     #:label-values `((name . ,type)))))
                background-job-counts)))
  #t)

(define-method (datastore-update-metrics!
                (datastore <sqlite-datastore>))
  (let* ((db-filename
          (slot-ref datastore 'database-file))
         (db-wal-filename
          (string-append db-filename "-wal"))

         (registry
          (slot-ref datastore 'metrics-registry))
         (builds-total
          (or (metrics-registry-fetch-metric registry "builds_total")
              (make-gauge-metric registry
                                 "builds_total"
                                 #:labels '(system))))
         (build-results-total
          (or (metrics-registry-fetch-metric registry "build_results_total")
              (make-gauge-metric registry
                                 "build_results_total"
                                 #:labels '(agent_id result))))
         (db-bytes
          (or (metrics-registry-fetch-metric registry
                                             "datastore_bytes")
              (make-gauge-metric
               registry "datastore_bytes"
               #:docstring "Size of the SQLite database file")))
         (db-wal-bytes
          (or (metrics-registry-fetch-metric registry
                                             "datastore_wal_bytes")
              (make-gauge-metric
               registry "datastore_wal_bytes"
               #:docstring "Size of the SQLite Write Ahead Log file")))
         (reader-threads-used-metric
          (or (metrics-registry-fetch-metric registry
                                             "datastore_reader_threads_used_total")
              (make-gauge-metric
               registry "datastore_reader_threads_used_total")))
         (writer-queue-length-metric
          (or (metrics-registry-fetch-metric registry
                                             "datastore_writer_queue_total")
              (make-gauge-metric
               registry "datastore_writer_queue_total"
               #:labels '(priority)))))

    (metric-set reader-threads-used-metric
                (vector-count
                 (lambda (_ proc)
                   (->bool proc))
                 (thread-pool-proc-vector
                  (slot-ref datastore 'reader-thread-pool))))

    (for-each
     (lambda (priority stats)
       (metric-set writer-queue-length-metric
                   (assq-ref stats 'length)
                   #:label-values `((priority . ,priority))))
     '(high default low)
     ((slot-ref datastore 'writer-thread-channel-queue-stats)))

    (fibers-let ((build-counts
                  (datastore-count-builds datastore))
                 (build-result-counts
                  (datastore-count-build-results datastore)))
      (for-each (match-lambda
                  ((system . count)
                   (metric-set builds-total
                               count
                               #:label-values
                               `((system . ,system)))))
                build-counts)
      (for-each (match-lambda
                  (((agent-id result) . count)
                   (metric-set build-results-total
                               count
                               #:label-values
                               `((agent_id . ,agent-id)
                                 (result   . ,result)))))
                build-result-counts))

    (metric-set db-bytes (stat:size (stat db-filename)))
    (metric-set db-wal-bytes (stat:size (stat db-wal-filename))))
  #t)

(define (call-with-time-tracking datastore thing thunk)
  (let* ((start-time (get-internal-real-time)))
    (call-with-values
        thunk
      (lambda vals
        (metric-observe-duration
         datastore
         thing
         (/ (- (get-internal-real-time) start-time)
            internal-time-units-per-second))
        (apply values vals)))))

(define* (metric-observe-duration datastore
                                  thing
                                  duration-seconds
                                  #:key (buckets %default-histogram-buckets))
  (define registry (slot-ref datastore 'metrics-registry))
  (define metric-name
    (string-append "datastore_" thing "_duration_seconds"))

  (let ((metric
         (or (metrics-registry-fetch-metric registry metric-name)
             (make-histogram-metric registry
                                    metric-name
                                    #:buckets buckets))))
    (metric-observe metric duration-seconds)))

(define (call-with-thread/delay-logging thread-pool proc)
  (call-with-thread thread-pool
                    proc
                    #:duration-logger
                    (lambda (duration)
                      (log-delay proc duration))))

(define* (call-with-writer-thread/delay-logging datastore proc
                                                #:key priority)
  (call-with-writer-thread datastore
                           proc
                           #:duration-logger
                           (lambda (duration)
                             (log-delay proc duration))
                           #:priority priority))

(define-exception-type &transaction-rollback-exception &exception
  make-transaction-rollback-exception
  transaction-rollback-exception?
  (return-value transaction-rollback-exception-return-value))

(define (datastore-excessive-write-delays? datastore)
  (let ((total-length
         (apply +
                (map
                 (lambda (stats)
                   (assq-ref stats 'length))
                 ((slot-ref datastore 'writer-thread-channel-queue-stats))))))
    (> total-length 100)))

(define %current-transaction-db
  (make-parameter #f))

(define* (datastore-call-with-transaction datastore proc
                                          #:key
                                          readonly?
                                          (immediate? (not readonly?))
                                          priority
                                          duration-metric-name
                                          (duration-metric-buckets
                                           %transaction-duration-histogram-buckets))
  (define (run-proc-within-transaction db)
    (define (attempt-begin)
      (with-exception-handler
          (lambda (exn)
            (match (exception-args exn)
              (('sqlite-exec 5 msg)
               (simple-format/safe
                (current-error-port)
                "warning: issue starting transaction (code: 5, proc: ~A): ~A\n"
                proc msg)
               #f)
              (_
               (simple-format/safe (current-error-port)
                                   "exception starting transaction\n")
               (raise-exception exn))))
        (lambda ()
          (sqlite-exec db (if immediate?
                              "BEGIN IMMEDIATE TRANSACTION;"
                              "BEGIN TRANSACTION;"))
          #t)
        #:unwind? #t))

    (define (attempt-commit)
      (with-exception-handler
          (lambda (exn)
            (match (exception-args exn)
              (('sqlite-exec 5 msg)
               (simple-format/safe
                (current-error-port)
                "warning: attempt commit (code: 5, proc: ~A): ~A\n"
                proc msg)
               #f)
              (_
               (simple-format/safe (current-error-port)
                                   "exception committing transaction\n")
               (raise-exception exn))))
        (lambda ()
          (sqlite-exec db "COMMIT TRANSACTION;")
          #t)
        #:unwind? #t))

    (if (attempt-begin)
        (with-exception-handler
            (lambda (exn)
              (if (transaction-rollback-exception? exn)
                  (begin
                    (sqlite-exec db "ROLLBACK TRANSACTION;")
                    (transaction-rollback-exception-return-value exn))
                  (begin
                    (simple-format/safe
                     (current-error-port)
                     "error: sqlite rolling back transaction (~A)\n"
                     exn)
                    (sqlite-exec db "ROLLBACK TRANSACTION;")
                    (raise-exception exn))))
          (lambda ()
            (call-with-values
                (lambda ()
                  (with-exception-handler
                      (lambda (exn)
                        (unless (transaction-rollback-exception? exn)
                          (backtrace))
                        (raise-exception exn))
                    (lambda ()
                      (parameterize ((%current-transaction-db db)
                                     ;; Set the arguments parameter for the
                                     ;; reader thread pool so that any nested
                                     ;; calls to call-with-thread for the
                                     ;; reader thread pool just use the writer
                                     ;; db connection and thus this
                                     ;; transaction
                                     ((thread-pool-arguments-parameter
                                       (slot-ref datastore 'reader-thread-pool))
                                      (list db)))
                        (call-with-delay-logging proc #:args (list db))))))
              (lambda vals
                (let loop ((success? (attempt-commit)))
                  (if success?
                      (apply values vals)
                      (loop (attempt-commit)))))))
          #:unwind? #t)

        ;; Database is busy, so retry
        (run-proc-within-transaction db)))

  (or (let ((db (%current-transaction-db)))
        ;; If already in a transaction
        (if db
            (call-with-delay-logging proc #:args (list db))
            #f))
      (call-with-thread
       (slot-ref datastore (if readonly?
                               'reader-thread-pool
                               'writer-thread-pool))
       run-proc-within-transaction
       #:channel
       (if readonly?
           (thread-pool-channel
            (slot-ref datastore 'reader-thread-pool))
           (slot-ref datastore
                     (assq-ref
                      '((high    . high-priority-writer-thread-channel)
                        (default . default-priority-writer-thread-channel)
                        (low     . low-priority-writer-thread-channel))
                      (or priority 'default))))
       #:duration-logger
       (lambda (duration-seconds)
         (when (and (not readonly?)
                    (> duration-seconds 2))
           (format/safe
            (current-error-port)
            "warning: ~a:\n  took ~4f seconds in transaction\n"
            proc
            duration-seconds))

         (when duration-metric-name
           (metric-observe-duration datastore
                                    duration-metric-name
                                    duration-seconds
                                    #:buckets duration-metric-buckets))))))

(define-method (datastore-find-agent
                (datastore <sqlite-datastore>)
                uuid)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT description FROM agents WHERE id = :id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:id uuid)

       (let ((result
              (match (sqlite-map
                      (match-lambda
                        (#(description)
                         `((description . ,description))))
                      statement)
                (() #f)
                ((agent) agent))))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-find-agent-by-name
                (datastore <sqlite-datastore>)
                name)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT id FROM agents WHERE name = :name"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:name name)

       (let ((result
              (match (sqlite-map
                      (match-lambda
                        (#(id) id))
                      statement)
                (() #f)
                ((agent) agent))))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-insert-dynamic-auth-token
                (datastore <sqlite-datastore>)
                token)
  (call-with-writer-thread
   datastore
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
INSERT INTO dynamic_auth_tokens (token) VALUES (:token)"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:token token)

       (sqlite-step-and-reset statement)))))

(define-method (datastore-dynamic-auth-token-exists?
                (datastore <sqlite-datastore>)
                token)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT 1 FROM dynamic_auth_tokens WHERE token = :token"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:token token)

       (let ((result
              (match (sqlite-map
                      (match-lambda
                        (#(1) #t))
                      statement)
                ((#t) #t)
                (() #f))))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-fetch-agent-tags
                (datastore <sqlite-datastore>)
                agent-id)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT key, value
FROM tags
INNER JOIN agent_tags
  ON tags.id = agent_tags.tag_id
WHERE agent_tags.agent_id = :agent_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:agent_id agent-id)

       (let ((result
              (list->vector
               (sqlite-fold
                (lambda (row result)
                  (match row
                    (#(key value)
                     `((,key . ,value)
                       ,@result))))
                '()
                statement))))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-new-agent
                (datastore <sqlite-datastore>)
                uuid
                name
                description)
  (call-with-writer-thread
   datastore
   (lambda (db)
     (insert-agent db uuid name description)))
  #t)

(define-method (datastore-list-agents
                (datastore <sqlite-datastore>))
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT id, name, description, active FROM agents ORDER BY id"
             #:cache? #t)))

       (let ((agents (sqlite-map
                       (match-lambda
                         (#(id name description active)
                          `((uuid        . ,id)
                            (name        . ,name)
                            (description . ,description)
                            (active      . ,(= active 1)))))
                       statement)))
         (sqlite-reset statement)

         agents)))))

(define-method (datastore-set-agent-active
                (datastore <sqlite-datastore>)
                agent-uuid
                active?)
  (unless (boolean? active?)
    (error "datastore-set-agent-active called with non-boolean"))

  (call-with-writer-thread
   datastore
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
UPDATE agents SET active = :active WHERE id = :uuid"
             #:cache? #t)))

       (sqlite-bind-arguments statement
                              #:uuid agent-uuid
                              #:active (if active? 1 0))

       (sqlite-step-and-reset statement))))
  active?)

(define-method (datastore-new-agent-password
                (datastore <sqlite-datastore>)
                agent-uuid
                password)
  (call-with-writer-thread
   datastore
   (lambda (db)
     (insert-agent-password db agent-uuid password)))
  #t)

(define-method (datastore-agent-password-exists?
                (datastore <sqlite-datastore>)
                uuid
                password)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT 1 FROM agent_passwords \
WHERE agent_id = :agent_id AND password = :password"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:agent_id uuid
        #:password password)

       (match (sqlite-step-and-reset statement)
         (#f #f)
         (#(1) #t))))))

(define-method (datastore-agent-list-passwords
                (datastore <sqlite-datastore>)
                uuid)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT password FROM agent_passwords WHERE agent_id = :agent_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:agent_id uuid)

       (let ((result (sqlite-map
                      (match-lambda
                        (#(password) password))
                      statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-replace-agent-tags
                (datastore <sqlite-datastore>)
                agent-id
                tags)
  (datastore-call-with-transaction
   datastore
   (lambda (db)
     (let ((delete-agent-tags-statement
            (sqlite-prepare
             db
             "
DELETE FROM agent_tags WHERE agent_id = :agent_id"
             #:cache? #t))
           (insert-tag-statement
            (sqlite-prepare
             db
             "
INSERT INTO tags (\"key\", \"value\") VALUES (:tagkey, :tagvalue)"
             #:cache? #t))
           (find-tag-statement
            (sqlite-prepare
             db
             "
SELECT id FROM tags WHERE key = :tag_key AND value = :tag_value"
             #:cache? #t))
           (agent-tags-statement
            (sqlite-prepare
             db
             "
INSERT INTO agent_tags (agent_id, tag_id) VALUES (:agent_id, :tag_id)"
             #:cache? #t)))

       (define (tag->id key value)
         (sqlite-bind-arguments find-tag-statement
                                #:tag_key key
                                #:tag_value value)
         (match (sqlite-step-and-reset find-tag-statement)
           (#(id) id)
           (#f
            (sqlite-bind-arguments insert-tag-statement
                                   #:tagkey key
                                   #:tagvalue value)
            (sqlite-step-and-reset insert-tag-statement)
            (last-insert-rowid db))))

       (define (insert-tag key value)
         (sqlite-bind-arguments agent-tags-statement
                                #:agent_id agent-id
                                #:tag_id (tag->id key value))
         (sqlite-step-and-reset agent-tags-statement))

       (sqlite-bind-arguments delete-agent-tags-statement
                              #:agent_id agent-id)
       (sqlite-step-and-reset delete-agent-tags-statement)
       (for-each
        (match-lambda
          ((('key   . key)
            ('value . value))
           (insert-tag key value))
          ((key . value) (insert-tag key value)))
        (if (vector? tags)
            (vector->list tags)
            tags)))))
  #t)

(define %derivation-outputs-cache
  (make-hash-table))

(define-method (datastore-store-derivation
                (datastore <sqlite-datastore>)
                derivation)
  (datastore-call-with-transaction
   datastore
   (lambda (db)
     (insert-derivation-and-return-outputs db derivation)
     (hash-clear! %derivation-outputs-cache))
   #:priority 'low
   #:duration-metric-name "store_derivation")

  #t)

(define-method (datastore-build-exists-for-derivation-outputs?
                (datastore <sqlite-datastore>)
                derivation)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT 1
FROM derivation_outputs
INNER JOIN derivation_outputs AS all_derivation_outputs
  ON all_derivation_outputs.output_id = derivation_outputs.output_id
INNER JOIN derivations
  ON derivations.id = all_derivation_outputs.derivation_id
INNER JOIN builds
  ON builds.derivation_id = derivations.id
WHERE derivation_outputs.derivation_id = :derivation_id
  AND (SELECT system_id FROM derivations WHERE id = :derivation_id) =
      derivations.system_id
  AND builds.canceled = 0
"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:derivation_id (db-find-derivation-id db derivation))

       (if (sqlite-step-and-reset statement)
           #t
           #f)))))

(define-method (datastore-build-required-by-another?
                (datastore <sqlite-datastore>)
                uuid)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT 1
FROM builds
INNER JOIN derivation_outputs
  ON builds.derivation_id = derivation_outputs.derivation_id
INNER JOIN outputs ON derivation_outputs.output_id = outputs.id
INNER JOIN derivation_outputs AS all_derivation_outputs
  ON outputs.id = all_derivation_outputs.output_id
INNER JOIN derivation_inputs
  ON derivation_inputs.derivation_output_id = all_derivation_outputs.id
INNER JOIN derivations AS dependent_derivations
  ON dependent_derivations.id = derivation_inputs.derivation_id
INNER JOIN builds AS dependent_builds
  ON dependent_builds.derivation_id = dependent_derivations.id
 AND dependent_builds.processed = 0
 AND dependent_builds.canceled = 0
WHERE builds.uuid = :uuid
"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:uuid uuid)

       (if (sqlite-step-and-reset statement)
           #t
           #f)))))

(define-method (datastore-list-related-derivations-with-no-build-for-outputs
                (datastore <sqlite-datastore>)
                derivation)
  (define (get-input-derivations-with-no-builds db derivation-id)
    (let ((statement
           (sqlite-prepare
            db
            "
SELECT derivations.id
FROM derivation_inputs
INNER JOIN derivation_outputs
  ON derivation_inputs.derivation_output_id = derivation_outputs.id
INNER JOIN derivations
  ON derivations.id = derivation_outputs.derivation_id
WHERE derivation_inputs.derivation_id = :derivation_id
  AND NOT EXISTS (
    SELECT 1
    FROM builds
    INNER JOIN derivation_outputs AS other_derivation_derivation_outputs
      ON other_derivation_derivation_outputs.derivation_id =
         builds.derivation_id
    INNER JOIN derivations AS other_derivations
      ON other_derivation_derivation_outputs.derivation_id =
         other_derivations.id
    INNER JOIN derivation_outputs AS all_other_derivation_derivation_outputs
      ON all_other_derivation_derivation_outputs.output_id =
         other_derivation_derivation_outputs.output_id
    WHERE all_other_derivation_derivation_outputs.derivation_id = derivations.id
      AND other_derivations.system_id = derivations.system_id
      AND builds.canceled = 0
  )
"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:derivation_id derivation-id)

      (let ((result (sqlite-map
                     (match-lambda
                       (#(derivation-id) derivation-id))
                     statement)))
        (sqlite-reset statement)

        result)))

  (define (get-derivation-name db derivation-id)
    (let ((statement
           (sqlite-prepare
            db
            "
SELECT name FROM derivations WHERE id = :id"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:id derivation-id)

      (match (sqlite-step-and-reset statement)
        (#(name) name))))

  (call-with-thread/delay-logging
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let loop ((derivation-ids (list (db-find-derivation-id db derivation)))
                (result '()))
       (let ((new-ids
              (delete-duplicates!
               (append-map! (lambda (derivation-id)
                              (get-input-derivations-with-no-builds
                               db
                               derivation-id))
                            derivation-ids))))

         (if (null? new-ids)
             (map (lambda (derivation-id)
                    (get-derivation-name db derivation-id))
                  (delete-duplicates! result))
             (loop new-ids
                   (append! result new-ids))))))))

(define-method (datastore-list-failed-builds-with-blocking-count
                (datastore <sqlite-datastore>)
                .
                args)
  (apply
   (lambda* (system #:key include-cancelled?)
     (call-with-thread
      (slot-ref datastore 'reader-thread-pool)
      (lambda (db)
        (let ((statement
               (sqlite-prepare
                db
                (string-append
                 "
SELECT *
FROM (
  SELECT
    builds.uuid,
    derivations.name,
    (
      WITH RECURSIVE related_derivations(id) AS (
        VALUES(builds.derivation_id)
      UNION
        SELECT derivation_inputs.derivation_id
        FROM derivation_outputs
        INNER JOIN related_derivations
          ON derivation_outputs.derivation_id = related_derivations.id
        INNER JOIN derivation_inputs
          ON derivation_outputs.id = derivation_inputs.derivation_output_id
      )
      SELECT COUNT(DISTINCT blocked_builds.uuid)
      FROM related_derivations
      INNER JOIN builds AS blocked_builds
        ON related_derivations.id = blocked_builds.derivation_id
      AND blocked_builds.processed = 0
      AND blocked_builds.canceled = 0
    ) AS blocking_count
  FROM builds
  INNER JOIN derivations
    ON derivations.id = builds.derivation_id
  LEFT JOIN build_results
    ON builds.id = build_results.build_id
  WHERE
    (
      (
        builds.processed = 1
        AND build_results.result = 'failure'"
                 (if include-cancelled?
                     "
      ) OR (
        builds.canceled = 1"
                     "")
                 "
      )
    )"
                 (if system
                     "
    AND derivations.system_id = :system_id"
                     "")
                 "
    AND NOT EXISTS (
      SELECT 1
      FROM derivation_outputs
      INNER JOIN derivation_outputs AS other_build_derivation_outputs
        ON derivation_outputs.output_id = other_build_derivation_outputs.output_id
      INNER JOIN builds AS other_builds
        ON other_build_derivation_outputs.derivation_id = other_builds.derivation_id
      INNER JOIN build_results AS other_build_results
        ON other_builds.id = other_build_results.build_id
      WHERE derivation_outputs.derivation_id = builds.derivation_id
      AND other_build_results.result = 'success'
    )
  ) AS data
  WHERE blocking_count > 0
  ORDER BY 3 DESC, 2, 1")
                #:cache? #t)))
          (when system
            (sqlite-bind-arguments statement
                                   #:system (db-system->system-id db system)))

          (let ((result (sqlite-map
                         (match-lambda
                           (#(uuid derivation-name blocked-count)
                            `((uuid            . ,uuid)
                              (derivation_name . ,derivation-name)
                              (blocked_count   . ,blocked-count))))
                         statement)))
            (sqlite-reset statement)

            result)))))
   args))

(define-method (datastore-list-builds-for-derivation-recursive-inputs
                (datastore <sqlite-datastore>)
                derivation)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
WITH RECURSIVE related_derivations(id) AS (
  VALUES(:derivation_id)
UNION
  SELECT derivation_outputs.derivation_id
  FROM derivation_outputs
  INNER JOIN derivation_inputs
    ON derivation_outputs.id = derivation_inputs.derivation_output_id
  INNER JOIN related_derivations
    ON related_derivations.id = derivation_inputs.derivation_id
)
SELECT builds.uuid
FROM builds
INNER JOIN related_derivations
  ON related_derivations.id = builds.derivation_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:derivation_id (db-find-derivation-id db derivation))

       (let ((result (sqlite-map
                      (match-lambda
                        (#(uuid) uuid))
                      statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-find-unprocessed-build-entry
                (datastore <sqlite-datastore>)
                uuid)
  (call-with-thread/delay-logging
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT derived_priority, all_inputs_built
FROM unprocessed_builds_with_derived_priorities
WHERE build_id = :build_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:build_id (db-find-build-id db uuid))

       (match (sqlite-step-and-reset statement)
         (#(derived-priority all-inputs-built)
          `((derived-priority . ,derived-priority)
            (all-inputs-build . ,(cond
                                  ((= 0 all-inputs-built) #f)
                                  ((= 1 all-inputs-built) #t)
                                  (else
                                   (error "unknown processed value"))))))
         (#f #f))))))

(define-method (datastore-insert-build-tags
                (datastore <sqlite-datastore>)
                build-uuid
                tags)
  (call-with-writer-thread
   datastore
   (lambda (db)
     (let ((insert-tag-statement
            (sqlite-prepare
             db
             "
INSERT INTO tags (\"key\", \"value\") VALUES (:tagkey, :tagvalue)"
             #:cache? #t))
           (find-tag-statement
            (sqlite-prepare
             db
             "
SELECT id FROM tags WHERE key = :tag_key AND value = :tag_value"
             #:cache? #t))
           (build-tags-statement
            (sqlite-prepare
             db
             "
INSERT INTO build_tags (build_id, tag_id) VALUES (:build_id, :tag_id)"
             #:cache? #t)))

       (define (tag->id key value)
         (sqlite-bind-arguments find-tag-statement
                                #:tag_key key
                                #:tag_value value)
         (match (sqlite-step-and-reset find-tag-statement)
           (#(id) id)
           (#f
            (sqlite-bind-arguments insert-tag-statement
                                   #:tagkey key
                                   #:tagvalue value)
            (sqlite-step-and-reset insert-tag-statement)
            (last-insert-rowid db))))

       (for-each
        (match-lambda
          ((key . value)
           (sqlite-bind-arguments build-tags-statement
                                  #:build_id (db-find-build-id db build-uuid)
                                  #:tag_id (tag->id key value))
           (sqlite-step-and-reset build-tags-statement)))
        (if (vector? tags)
            (vector->list tags)
            tags)))))
  #t)

(define-method (datastore-cancel-build
                (datastore <sqlite-datastore>)
                uuid)
  (datastore-call-with-transaction
   datastore
   (lambda (db)
     (let ((statement (sqlite-prepare
                       db
                       "
UPDATE builds SET canceled = 1 WHERE uuid = :uuid"
                       #:cache? #t)))
       (sqlite-bind-arguments
        statement
        #:uuid uuid)

       (sqlite-step-and-reset statement))

     (let ((statement (sqlite-prepare
                       db
                       "
DELETE FROM unprocessed_builds_with_derived_priorities
  WHERE build_id = (
    SELECT id FROM builds WHERE uuid = :uuid
)"
                       #:cache? #t)))
       (sqlite-bind-arguments
        statement
        #:uuid uuid)

       (sqlite-step-and-reset statement))))
  #t)

(define (db-get-build-priority db build-id)
  (let ((statement
         (sqlite-prepare
          db
          "
SELECT priority FROM builds WHERE id = :build_id"
          #:cache? #t)))

    (sqlite-bind-arguments
     statement
     #:build_id build-id)

    (vector-ref (sqlite-step-and-reset statement)
                0)))

(define (get-derived-priority db build-id)
  (let ((statement
         (sqlite-prepare
          db
          "
SELECT max(dependent_unprocessed_builds_with_derived_priorities.derived_priority)
FROM builds
INNER JOIN derivation_outputs
  ON builds.derivation_id = derivation_outputs.derivation_id
INNER JOIN derivation_outputs AS all_derivation_outputs
  ON all_derivation_outputs.output_id = derivation_outputs.output_id
INNER JOIN derivation_inputs
  ON derivation_inputs.derivation_output_id = all_derivation_outputs.id
INNER JOIN builds AS dependent_builds
  ON dependent_builds.processed = 0
 AND dependent_builds.canceled = 0
 AND dependent_builds.derivation_id = derivation_inputs.derivation_id
INNER JOIN unprocessed_builds_with_derived_priorities
  AS dependent_unprocessed_builds_with_derived_priorities
  ON dependent_builds.id =
     dependent_unprocessed_builds_with_derived_priorities.build_id
WHERE builds.id = :build_id"
          #:cache? #t)))

    (sqlite-bind-arguments
     statement
     #:build_id build-id)

    (match (sqlite-step-and-reset statement)
      (#(#f)
       (db-get-build-priority db build-id))
      (#(derived-priority)
       derived-priority))))

(define (update-unprocessed-builds-with-higher-derived-priorities
         db
         build-id
         derived-priority)
  ;; Recursively find builds for all missing outputs that this build takes
  ;; as inputs. These builds should have a derived priority of at least the
  ;; derived priority of this build
  (let ((find-builds-statement
         (sqlite-prepare
          db
          "
WITH RECURSIVE relevant_builds (id) AS (
  VALUES (:build_id)
UNION
  SELECT builds.id
  FROM relevant_builds
  INNER JOIN builds AS relevant_builds_full
    ON relevant_builds.id = relevant_builds_full.id
  INNER JOIN derivation_inputs
    ON relevant_builds_full.derivation_id = derivation_inputs.derivation_id
  INNER JOIN derivation_outputs
    ON derivation_inputs.derivation_output_id = derivation_outputs.id
  INNER JOIN unbuilt_outputs
    ON unbuilt_outputs.output_id = derivation_outputs.output_id
  INNER JOIN derivation_outputs AS all_derivation_outputs
    ON all_derivation_outputs.output_id = unbuilt_outputs.output_id
  INNER JOIN builds
    ON builds.processed = 0
   AND builds.derivation_id = all_derivation_outputs.derivation_id
)
SELECT build_id
FROM relevant_builds
INNER JOIN unprocessed_builds_with_derived_priorities
  ON relevant_builds.id = unprocessed_builds_with_derived_priorities.build_id
WHERE unprocessed_builds_with_derived_priorities.derived_priority <
      :derived_priority"
          #:cache? #t))

        (update-derived-priority-statement
         (sqlite-prepare
          db
          "
UPDATE unprocessed_builds_with_derived_priorities
SET derived_priority = :derived_priority
WHERE build_id = :build_id"
          #:cache? #t)))

    (sqlite-bind-arguments
     find-builds-statement
     #:build_id build-id
     #:derived_priority derived-priority)

    (let ((builds-to-update
           (call-with-delay-logging
            (lambda ()
              (sqlite-map (lambda (row)
                            (vector-ref row 0))
                          find-builds-statement)))))
      (sqlite-reset find-builds-statement)

      (map (lambda (id)
             (sqlite-bind-arguments update-derived-priority-statement
                                    #:build_id id
                                    #:derived_priority derived-priority)
             (sqlite-step-and-reset
              update-derived-priority-statement))
           builds-to-update))))

(define (datastore-update-unprocessed-builds-with-lower-derived-priorities
         datastore
         uuid
         explicit-priority-lower-bound)
  (define builds-to-consider
    (call-with-thread/delay-logging
     (slot-ref datastore 'reader-thread-pool)
     (lambda (db)
       ;; Recursively find builds for all missing outputs that this build
       ;; takes as inputs. The order is important here, since we want to
       ;; compute the new derived priorities, starting with the root of the
       ;; graph (the build-id build) and working down, as each level is
       ;; dependent on the derived priorities of the level above.
       (let* ((build-id
               (db-find-build-id db uuid))
              (priority-lower-bound
               (or explicit-priority-lower-bound
                   (get-derived-priority db build-id)))
              (statement
               (sqlite-prepare
                db
                "
WITH RECURSIVE relevant_builds (id, level) AS (
  VALUES (:build_id, 0)
UNION
  SELECT builds.id, level+1
  FROM relevant_builds
  INNER JOIN builds AS relevant_builds_full
    ON relevant_builds.id = relevant_builds_full.id
  INNER JOIN derivation_inputs
    ON relevant_builds_full.derivation_id = derivation_inputs.derivation_id
  INNER JOIN derivation_outputs
    ON derivation_inputs.derivation_output_id = derivation_outputs.id
  INNER JOIN unbuilt_outputs
    ON unbuilt_outputs.output_id = derivation_outputs.output_id
  INNER JOIN derivation_outputs AS all_derivation_outputs
    ON all_derivation_outputs.output_id = unbuilt_outputs.output_id
  INNER JOIN builds
    ON builds.processed = 0
   AND builds.canceled = 0
   AND builds.derivation_id = all_derivation_outputs.derivation_id
)
SELECT build_id, MAX(level)
FROM relevant_builds
INNER JOIN unprocessed_builds_with_derived_priorities
  ON relevant_builds.id = unprocessed_builds_with_derived_priorities.build_id
WHERE unprocessed_builds_with_derived_priorities.derived_priority > :priority
GROUP BY build_id
ORDER BY level ASC"
                #:cache? #t)))

         (sqlite-bind-arguments
          statement
          #:build_id build-id
          #:priority priority-lower-bound)

         (let ((builds-to-consider
                (call-with-delay-logging
                 (lambda ()
                   (sqlite-map (lambda (row)
                                 (vector-ref row 0))
                               statement)))))
           (sqlite-reset statement)

           builds-to-consider)))))

  (for-each
   (lambda (build-id)
     (datastore-call-with-transaction
      datastore
      (lambda (db)
        (let ((statement
               (sqlite-prepare
                db
                "
UPDATE unprocessed_builds_with_derived_priorities
SET derived_priority = :derived_priority
WHERE build_id = :build_id"
                #:cache? #t))

              (new-derived-priority
               (get-derived-priority db build-id)))

          (sqlite-bind-arguments statement
                                 #:build_id build-id
                                 #:derived_priority new-derived-priority)
          (sqlite-step-and-reset statement)))))
   builds-to-consider))


(define-method (datastore-update-build-priority
                (datastore <sqlite-datastore>)
                .
                rest)

  (define (db-get-unprocessed-builds-entry db build-id)
    (let ((statement
           (sqlite-prepare
            db
            "
SELECT derived_priority, all_inputs_built
FROM unprocessed_builds_with_derived_priorities
WHERE build_id = :build_id"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:build_id build-id)

      (match (sqlite-step-and-reset statement)
        (#(derived-priority all-inputs-built)
         (values derived-priority
                 (= 1 all-inputs-built))))))

  (define (db-update-build-priority db build-id new-priority)
    (let ((statement
           (sqlite-prepare
            db
            "
UPDATE builds
SET priority = :priority
WHERE id = :build_id"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:priority new-priority
       #:build_id build-id)

      (sqlite-step-and-reset statement))
    #t)

  (define (db-update-build-derived-priority db build-id new-derived-priority)
    (let ((statement
           (sqlite-prepare
            db
            "
UPDATE unprocessed_builds_with_derived_priorities
SET derived_priority = :derived_priority
WHERE build_id = :build_id"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:derived_priority new-derived-priority
       #:build_id build-id)

      (sqlite-step-and-reset statement))
    #t)

  (apply
   (lambda* (uuid new-priority
                  #:key skip-updating-derived-priorities?
                  override-derived-priority)
     (let ((build-id
            old-priority
            old-derived-priority
            (call-with-thread
             (slot-ref datastore 'reader-thread-pool)
             (lambda (db)
               (let* ((build-id
                       (db-find-build-id db uuid))
                      (derived-priority
                       all-inputs-built?
                       (db-get-unprocessed-builds-entry db build-id)))
                 (values
                  build-id
                  (db-get-build-priority db build-id)
                  derived-priority))))))

       (unless (and (= old-priority new-priority)
                    (or (not override-derived-priority)
                        (= old-derived-priority
                           override-derived-priority)))
         (datastore-call-with-transaction
          datastore
          (lambda (db)
            (db-update-build-priority db
                                      build-id
                                      new-priority)

            (let ((old-derived-priority
                   all-inputs-built?
                   ;; Fetch old-derived-priority inside the transaction
                   (db-get-unprocessed-builds-entry
                    db
                    build-id))
                  (new-derived-priority
                   (or override-derived-priority
                       (max new-priority
                            (get-derived-priority db build-id)))))

              (unless (= old-derived-priority
                         new-derived-priority)
                (db-update-build-derived-priority db
                                                  build-id
                                                  new-derived-priority))

              (unless (or all-inputs-built?
                          skip-updating-derived-priorities?)
                (when (> new-derived-priority
                         old-derived-priority)
                  (update-unprocessed-builds-with-higher-derived-priorities
                   db
                   build-id
                   new-derived-priority))))))

         ;; Potentially reduce the derived priorities of builds feeding in to
         ;; this build. It isn't ideal that this happens outside of the above
         ;; transaction, but since there could be lots of builds to update the
         ;; priority of, and a new derived priority has to be calculated for
         ;; each one, it's better to handle it afterwards.
         (when (and (not skip-updating-derived-priorities?)
                    (< new-priority old-priority))
           (datastore-update-unprocessed-builds-with-lower-derived-priorities
            datastore
            uuid
            ;; This acts as a lower bound, since builds feeding in to this
            ;; build can't have a derived priority less than new-priority
            new-priority))))
     #t)
   rest))

(define-method (datastore-count-build-results
                (datastore <sqlite-datastore>))
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT agent_id, result, count FROM build_results_counts"
             #:cache? #t)))

       (let ((result
              (sqlite-map
               (match-lambda
                 (#(agent_id result count)
                  (cons (list agent_id result) count)))
               statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-insert-build-result
                (datastore <sqlite-datastore>)
                build-uuid agent-id result failure-reason)
  (define (increment-count db)
    (let ((statement
           (sqlite-prepare
            db
            "
UPDATE build_results_counts
SET count = count + 1
WHERE agent_id = :agent_id
  AND result = :result
RETURNING count"
            #:cache? #t))
          (insert-statement
           (sqlite-prepare
            db
            "
INSERT INTO build_results_counts (agent_id, result, count)
VALUES (:agent_id, :result, 1)"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:agent_id agent-id
       #:result result)

      (match (sqlite-step-and-reset statement)
        (#(count) #t)
        (#f
         (sqlite-bind-arguments
          insert-statement
          #:agent_id agent-id
          #:result result)

         (sqlite-step-and-reset insert-statement)

         #t))))

  (call-with-writer-thread/delay-logging
   datastore
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
INSERT INTO build_results (
  build_id, agent_id, result, failure_reason
) VALUES (:build_id, :agent_id, :result, :failure_reason)"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:build_id (db-find-build-id db build-uuid)
        #:agent_id agent-id
        #:result result
        #:failure_reason failure-reason)

       (sqlite-step-and-reset statement))

     (increment-count db)))
  #t)

(define-method (datastore-update-unprocessed-builds-for-build-success
                (datastore <sqlite-datastore>)
                build-uuid)
  (define (all-inputs-built? db build-id)
    (let ((statement
           (sqlite-prepare
            db
            "
SELECT 1
FROM derivation_inputs
INNER JOIN derivation_outputs
  ON derivation_inputs.derivation_output_id = derivation_outputs.id
INNER JOIN unbuilt_outputs
  ON unbuilt_outputs.output_id = derivation_outputs.output_id
INNER JOIN builds
  ON builds.derivation_id = derivation_inputs.derivation_id
WHERE builds.id = :build_id
LIMIT 1"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:build_id build-id)

      (match (sqlite-step-and-reset statement)
        (#f #t)
        (#(1) #f))))

  (define (all-build-ids db)
    (let ((statement
           (sqlite-prepare
            db
            "
SELECT input_builds.id
FROM builds
INNER JOIN derivation_outputs
  ON builds.derivation_id = derivation_outputs.derivation_id
INNER JOIN derivation_outputs AS all_derivation_outputs
  ON all_derivation_outputs.output_id = derivation_outputs.output_id
INNER JOIN derivation_inputs
  ON derivation_inputs.derivation_output_id = all_derivation_outputs.id
INNER JOIN builds AS input_builds
  ON input_builds.processed = 0
 AND input_builds.canceled = 0
 AND input_builds.derivation_id = derivation_inputs.derivation_id
WHERE builds.id = :build_id"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:build_id (db-find-build-id db build-uuid))

      (let ((result
             (sqlite-fold
              (lambda (row result)
                (match row
                  (#(build-id)
                   (if (all-inputs-built? db build-id)
                       (cons build-id result)
                       result))))
              '()
              statement)))
        (sqlite-reset statement)

        result)))

  (let ((build-ids
         (call-with-thread/delay-logging
          (slot-ref datastore 'reader-thread-pool)
          (lambda (db)
            (all-build-ids db)))))
    (call-with-writer-thread/delay-logging
     datastore
     (lambda (db)
       (let ((statement
              (sqlite-prepare
               db
               "
UPDATE unprocessed_builds_with_derived_priorities
SET all_inputs_built = 1
WHERE build_id = :build_id"
               #:cache? #t)))

         (for-each
          (lambda (build-id)
            (sqlite-bind-arguments statement
                                   #:build_id build-id)
            (sqlite-step-and-reset statement))
          build-ids)

         #t)))))

(define-method (datastore-remove-build-allocation
                (datastore <sqlite-datastore>)
                build-uuid agent-id)
  (call-with-writer-thread/delay-logging
   datastore
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
DELETE FROM allocated_builds
 WHERE build_id = :build_id
   AND agent_id = :agent_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:build_id (db-find-build-id db build-uuid)
        #:agent_id agent-id)

       (sqlite-step-and-reset statement))))
  #t)

(define-method (datastore-mark-build-as-processed
                (datastore <sqlite-datastore>)
                build-uuid end-time)
  (call-with-writer-thread/delay-logging
   datastore
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
UPDATE builds
SET processed = 1, end_time = :end_time
WHERE id = :build_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:end_time (or end-time "")
        #:build_id (db-find-build-id db build-uuid))

       (sqlite-step-and-reset statement))

     (let ((statement (sqlite-prepare
                       db
                       "
DELETE FROM unprocessed_builds_with_derived_priorities
  WHERE build_id = (
    SELECT id FROM builds WHERE uuid = :uuid
)"
                       #:cache? #t)))
       (sqlite-bind-arguments
        statement
        #:uuid build-uuid)

       (sqlite-step-and-reset statement))))
  #t)

(define-method (datastore-delete-relevant-outputs-from-unbuilt-outputs
                (datastore <sqlite-datastore>)
                build-uuid)
  (call-with-writer-thread/delay-logging
   datastore
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
DELETE FROM unbuilt_outputs
WHERE output_id IN (
  SELECT derivation_outputs.output_id
  FROM derivation_outputs
  INNER JOIN builds
    ON builds.derivation_id = derivation_outputs.derivation_id
  WHERE builds.id = :build_id
)"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:build_id (db-find-build-id db build-uuid))

       (sqlite-step-and-reset statement)
       #t))))

(define-method (datastore-store-output-metadata
                (datastore <sqlite-datastore>)
                build-uuid
                output-metadata)
  (call-with-writer-thread/delay-logging
   datastore
   (lambda (db)
     (define (name->output-id name)
       (let ((statement
              (sqlite-prepare
               db
               "
SELECT derivation_outputs.id
FROM derivation_outputs
INNER JOIN builds
  ON builds.derivation_id = derivation_outputs.derivation_id
WHERE builds.uuid = :build_uuid AND derivation_outputs.name = :name"
               #:cache? #t)))

         (sqlite-bind-arguments
          statement
          #:build_uuid build-uuid
          #:name name)

         (match (sqlite-step-and-reset statement)
           (#(id) id))))

     (sqlite-exec
      db
      (string-append
       "
INSERT INTO output_metadata (build_id, derivation_output_id,
                             hash, size, store_references)
VALUES "
       (string-join
        (map (lambda (output)
               (simple-format
                #f "('~A', ~A, '~A', ~A, '~A')"
                (db-find-build-id db build-uuid)
                (name->output-id (assoc-ref output "name"))
                (assoc-ref output "hash")
                (assoc-ref output "size")
                (string-join
                 (vector->list (assoc-ref output "references"))
                 " ")))
             output-metadata)
        ", ")))
     #t)))

(define-method (datastore-store-build-start
                (datastore <sqlite-datastore>)
                build-uuid
                agent-id)
  (call-with-writer-thread
   datastore
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
INSERT INTO build_starts (
  build_id, agent_id, start_time
) VALUES (:build_id, :agent_id, datetime('now'))
RETURNING id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:build_id (db-find-build-id db build-uuid)
        #:agent_id agent-id)

       (match (sqlite-step-and-reset statement)
         (#(id) id))))))

(define-method (datastore-find-build-start
                (datastore <sqlite-datastore>)
                build-start-id)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT builds.uuid, agent_id, start_time
FROM build_starts
INNER JOIN builds ON build_starts.build_id = builds.id
WHERE build_starts.id = :id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:id build-start-id)

       (match (sqlite-step-and-reset statement)
         (#(build_id agent_id start_time)
          `((build-id   . ,build_id)
            (agent-id   . ,agent_id)
            (start-time . ,(match (strptime "%F %T" start_time)
                             ((parts . _) parts))))))))))

(define-method (datastore-find-build-starts
                (datastore <sqlite-datastore>)
                .
                args)
  (apply
   (lambda* (build-uuid #:key limit agent-id)
     (call-with-thread
      (slot-ref datastore 'reader-thread-pool)
      (lambda (db)
        (let ((statement
               (sqlite-prepare
                db
                (string-append
                 "
SELECT start_time, agent_id
FROM build_starts
WHERE build_id = :build_id"
                 (if agent-id
                     "
  AND agent_id = :agent_id"
                     "")
                 "
ORDER BY start_time DESC"
                 (if limit
                     "
LIMIT :limit"
                     ""))
                #:cache? #t)))

          (apply sqlite-bind-arguments
                 statement
                 (append
                  (list #:build_id (db-find-build-id db build-uuid))
                  (if agent-id
                      (list #:agent_id agent-id)
                      '())
                  (if limit
                      (list #:limit limit)
                      '())))

          (let ((result
                 (sqlite-map
                  (match-lambda
                    (#(start_time agent_id)
                     `((start-time . ,(match (strptime "%F %T" start_time)
                                        ((parts . _) parts)))
                       (agent-id   . ,agent_id))))
                  statement)))
            (sqlite-reset statement)

            result)))))
   args))

(define (insert-setup-failure-and-remove-allocation
         db
         build-id
         agent-id
         failure-reason)
  (sqlite-exec
   db
   (string-append
    "
DELETE FROM allocated_builds WHERE build_id = '"
    (number->string build-id)
    "' AND agent_id = '"
    agent-id
    "'"))

  (sqlite-exec
   db
   (string-append
    "
INSERT INTO setup_failures (
  build_id, agent_id, failure_reason
) VALUES ('"
    (number->string build-id) "', '"
    agent-id "', '"
    failure-reason
    "')"))

  (last-insert-rowid db))

(define-method (datastore-store-setup-failure/missing-inputs
                (datastore <sqlite-datastore>)
                build-uuid
                agent-id
                missing-inputs)
  (define (insert-missing-inputs db setup-failure-id missing-inputs)
    (sqlite-exec
     db
     (string-append
      "
INSERT INTO setup_failure_missing_inputs (
  setup_failure_id, missing_input_store_path
) VALUES "
      (string-join
       (map (lambda (missing-input)
              (simple-format #f "(~A, '~A')"
                             setup-failure-id missing-input))
            missing-inputs)
       ", "))))

  (define (handle-inserting-unprocessed-hook-event db build-uuid missing-inputs)
    (insert-unprocessed-hook-event
     db
     "build-missing-inputs"
     (list build-uuid
           missing-inputs)))

  (datastore-call-with-transaction
   datastore
   (lambda (db)
     (let* ((build-id (db-find-build-id db build-uuid))
            (setup-failure-id
             (insert-setup-failure-and-remove-allocation db
                                                         build-id
                                                         agent-id
                                                         "missing_inputs")))
       (insert-missing-inputs db setup-failure-id missing-inputs))
     ;; TODO This logic should be part of the coordinator, but it's here to be
     ;; inside the transaction
     (handle-inserting-unprocessed-hook-event db build-uuid missing-inputs))
   #:duration-metric-name "store_setup_failure_missing_inputs")

  (metric-increment
   (metrics-registry-fetch-metric (slot-ref datastore 'metrics-registry)
                                  "setup_failures_total")
   #:label-values `((agent_id . ,agent-id)
                    (reason   . "missing_inputs")))
  #t)

(define-method (datastore-list-setup-failure-missing-inputs
                (datastore <sqlite-datastore>)
                setup-failure-id)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT missing_input_store_path
FROM setup_failure_missing_inputs
WHERE setup_failure_id = :id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:id setup-failure-id)

       (let ((result (sqlite-map
                      (match-lambda
                        (#(missing-input) missing-input))
                      statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-store-setup-failure
                (datastore <sqlite-datastore>)
                build-uuid
                agent-id
                failure-reason)
  (call-with-writer-thread
   datastore
   (lambda (db)
     (insert-setup-failure-and-remove-allocation db
                                                 (db-find-build-id db build-uuid)
                                                 agent-id
                                                 failure-reason)

     (metric-increment
      (metrics-registry-fetch-metric (slot-ref datastore 'metrics-registry)
                                     "setup_failures_total")
      #:label-values `((agent_id . ,agent-id)
                       (reason   . ,failure-reason)))))
  #t)


(define-method (datastore-count-builds
                (datastore <sqlite-datastore>))
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT system_id, count
FROM builds_counts"
             #:cache? #t)))

       (let ((result
              (sqlite-map
               (match-lambda
                 (#(system-id count)
                  (cons (db-system-id->system db system-id) count)))
               statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-for-each-build
                (datastore <sqlite-datastore>)
                proc)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT uuid FROM builds ORDER BY id"
             #:cache? #t)))

       (let loop ((row (sqlite-step statement)))
         (match row
           (#(uuid)
            (proc uuid)

            (loop (sqlite-step statement)))
           (#f
            (sqlite-reset statement)

            #t)))))))

(define (db-find-build-id db uuid)
  (let ((statement
         (sqlite-prepare
          db
          "
SELECT id FROM builds WHERE uuid = :uuid"
          #:cache? #t)))

    (sqlite-bind-arguments
     statement
     #:uuid uuid)

    (match (sqlite-step-and-reset statement)
      (#f #f)
      (#(id) id))))

(define-method (datastore-find-build
                (datastore <sqlite-datastore>)
                uuid)
  (call-with-thread/delay-logging
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT uuid, derivations.name, priority, processed, canceled, created_at, end_time
FROM builds
INNER JOIN derivations
  ON derivations.id = builds.derivation_id
WHERE uuid = :uuid"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:uuid uuid)

       (match (sqlite-step-and-reset statement)
         (#(uuid derivation_name priority processed canceled
                 created_at end_time)
          `((uuid            . ,uuid)
            (derivation-name . ,derivation_name)
            (priority        . ,priority)
            (processed       . ,(cond
                                 ((= 0 processed) #f)
                                 ((= 1 processed) #t)
                                 (else
                                  (error "unknown processed value"))))
            (canceled        . ,(cond
                                 ((= 0 canceled) #f)
                                 ((= 1 canceled) #t)
                                 (else
                                  (error "unknown canceled value"))))
            (created-at      . ,(if (string? created_at)
                                    (match (strptime "%F %T" created_at)
                                      ((parts . _) parts))
                                    #f))
            (end-time        . ,(if (string? end_time)
                                    (match (strptime "%F %T" end_time)
                                      ((parts . _) parts))
                                    #f))))
         (#f #f))))))

(define-method (datastore-fold-builds
                (datastore <sqlite-datastore>)
                .
                rest)
  (define* (fold-builds proc
                        initial
                        #:key
                        (tags '())
                        (not-tags '())
                        (systems '())
                        (not-systems '())
                        (processed 'unset)
                        (canceled 'unset)
                        (priority-> 'unset)
                        (priority-< 'unset)
                        (created-at-> 'unset)
                        (created-at-< 'unset)
                        (after-id #f)
                        (limit #f)
                        ;; other-builds-dependent or no-dependent-builds
                        (relationship 'unset))
    (call-with-thread
     (slot-ref datastore 'reader-thread-pool)
     (lambda (db)
       (define tag->expression
         (let ((statement
                (sqlite-prepare
                 db
                 "
SELECT id FROM tags WHERE key = :key AND value = :value"
                 #:cache? #t))
               (key-statement
                (sqlite-prepare
                 db
                 "
SELECT 1 FROM tags WHERE key = :key LIMIT 1"
                 #:cache? #t)))
           (lambda (tag not?)
             (match tag
               ((key . value)
                (sqlite-bind-arguments statement
                                       #:key key
                                       #:value value)

                (match (sqlite-step-and-reset statement)
                  (#(id)
                   (string-append
                    (if not? "NOT " "")
                    "EXISTS (SELECT 1 FROM build_tags WHERE build_id = builds.id AND tag_id = "
                    (number->string id)
                    ")"))
                  (#f #f)))
               (key
                (sqlite-bind-arguments key-statement
                                       #:key key)

                (let ((tag-with-key-exists?
                       (->bool (sqlite-step-and-reset key-statement))))
                  (if tag-with-key-exists?
                      (let ((result
                             (string-append
                              "("
                              (if not? "NOT " "")
                              "
EXISTS (
  SELECT 1
  FROM build_tags
  INNER JOIN tags ON build_tags.tag_id = tags.id
  WHERE build_id = builds.id
    AND tags.key = '"
                              key "'
)"
                              ")")))
                        result)
                      (if not?
                          "TRUE"
                          "FALSE"))))))))

       (let ((tag-expressions
              (map (lambda (tag)
                     (tag->expression tag #f))
                   tags))
             (not-tag-expressions
              (filter-map (lambda (tag)
                            (tag->expression tag #t))
                          not-tags)))

         ;; If one of the requested tags doesn't exist, nothing can be tagged to
         ;; it, so just return nothing
         (if (memq #f tag-expressions)
             '()
             (let* ((where-needed?
                     (or (not (null? tag-expressions))
                         (not (null? not-tag-expressions))
                         (not (null? systems))
                         (not (null? not-systems))
                         (not (eq? priority-> 'unset))
                         (not (eq? priority-< 'unset))
                         (not (eq? created-at-> 'unset))
                         (not (eq? created-at-< 'unset))
                         (not (eq? processed 'unset))
                         (not (eq? canceled 'unset))
                         (not (eq? relationship 'unset))
                         after-id))
                    (query
                     (string-append
                      "
SELECT uuid, derivations.name, priority, processed, canceled, created_at, end_time
FROM builds
INNER JOIN derivations
  ON builds.derivation_id = derivations.id
"
                      (if where-needed?
                          (string-append
                           "WHERE\n"
                           (string-join
                            (append
                             (let ((all-tag-expressions
                                    (append tag-expressions
                                            not-tag-expressions)))
                               (if (null? all-tag-expressions)
                                   '()
                                   all-tag-expressions))
                             (if (null? systems)
                                 '()
                                 (list
                                  (string-append
                                   "("
                                   (string-join
                                    (map (lambda (system)
                                           (simple-format
                                            #f
                                            "derivations.system_id = ~A"
                                            (db-system->system-id db system)))
                                         systems)
                                    " OR ")
                                   ")")))
                             (map (lambda (system)
                                    (simple-format
                                     #f "derivations.system_id != ~A"
                                     (db-system->system-id db system)))
                                  not-systems)
                             (if (number? priority->)
                                 (list
                                  (simple-format #f "priority > ~A" priority->))
                                 '())
                             (if (number? priority-<)
                                 (list
                                  (simple-format #f "priority < ~A" priority-<))
                                 '())
                             (if (string? created-at->)
                                 (list
                                  (simple-format #f "created_at > '~A'" created-at->))
                                 '())
                             (if (string? created-at-<)
                                 (list
                                  (simple-format #f "created_at < '~A'" created-at-<))
                                 '())
                             (cond
                              ((eq? processed #t) '("processed = 1"))
                              ((eq? processed #f) '("processed = 0"))
                              (else '()))
                             (cond
                              ((eq? canceled #t) '("canceled = 1"))
                              ((eq? canceled #f) '("canceled = 0"))
                              (else '()))
                             (if after-id
                                 '("uuid > :after_id")
                                 '())
                             (if (not (eq? relationship 'unset))
                                 (list
                                  (string-append
                                   (match relationship
                                     ('other-builds-dependent "EXISTS")
                                     ('no-dependent-builds "NOT EXISTS"))
                                   " (
SELECT 1
FROM derivation_outputs
INNER JOIN outputs ON derivation_outputs.output_id = outputs.id
INNER JOIN derivation_outputs AS all_derivation_outputs
  ON outputs.id = all_derivation_outputs.output_id
INNER JOIN derivation_inputs
  ON derivation_inputs.derivation_output_id = all_derivation_outputs.id
INNER JOIN builds AS dependent_builds
  ON dependent_builds.derivation_id = derivation_inputs.derivation_id
 AND dependent_builds.processed = 0
 AND dependent_builds.canceled = 0
WHERE derivation_outputs.derivation_id = builds.derivation_id)"))
                                 '()))
                            " AND ")
                           "\n")
                          "")
                      (if limit
                          (string-append "LIMIT " (number->string limit) "\n")
                          "")))
                    (statement
                     (sqlite-prepare db query #:cache? #t)))

               (define row->alist
                 (match-lambda
                   (#(uuid derivation_name priority processed canceled
                           created_at end_time)
                    `((uuid            . ,uuid)
                      (derivation-name . ,derivation_name)
                      (priority        . ,priority)
                      (processed       . ,(cond
                                           ((= 0 processed) #f)
                                           ((= 1 processed) #t)
                                           (else
                                            (error
                                             "unknown processed value"))))
                      (canceled        . ,(cond
                                           ((= 0 canceled) #f)
                                           ((= 1 canceled) #t)
                                           (else
                                            (error "unknown canceled value"))))
                      (created-at      . ,(if (string? created_at)
                                              (match (strptime "%F %T"
                                                               created_at)
                                                ((parts . _) parts)
                                                (#f
                                                 (error
                                                  (simple-format
                                                   #f
                                                   "error parsing created_at ~A (~A)"
                                                   created_at
                                                   uuid))))
                                              #f))
                      (end-time        . ,(if (string? end_time)
                                              (match (strptime "%F %T"
                                                               end_time)
                                                ((parts . _) parts)
                                                (#f
                                                 (error
                                                  (simple-format
                                                   #f
                                                   "error parsing end_time ~A (~A)"
                                                   end_time
                                                   uuid))))
                                              #f))))))

               (when after-id
                 (sqlite-bind-arguments
                  statement
                  #:after_id after-id))

               (let ((result
                      (sqlite-fold
                       (lambda (row result)
                         (proc (row->alist row) result))
                       initial
                       statement)))
                 (sqlite-reset statement)

                 result)))))))

  (apply fold-builds rest))

(define-method (datastore-fetch-build-tags
                (datastore <sqlite-datastore>)
                build-uuid)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT key, value
FROM tags
INNER JOIN build_tags
  ON tags.id = build_tags.tag_id
WHERE build_tags.build_id = :build_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:build_id (db-find-build-id db build-uuid))

       (let ((result
              (list->vector
               (sqlite-fold
                (lambda (row result)
                  (match row
                    (#(key value)
                     `((,key . ,value)
                       ,@result))))
                '()
                statement))))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-find-build-result
                (datastore <sqlite-datastore>)
                build-uuid)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT agent_id, result, failure_reason
FROM build_results
WHERE build_id = :build_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:build_id (db-find-build-id db build-uuid))

       (match (sqlite-step-and-reset statement)
         (#(agent_id result failure_reason)
          `((agent_id       . ,agent_id)
            (result         . ,result)
            (failure_reason . ,failure_reason)))
         (#f #f))))))

(define-method (datastore-find-build-derivation-system
                (datastore <sqlite-datastore>)
                build-uuid)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT systems.system
FROM builds
INNER JOIN derivations ON builds.derivation_id = derivations.id
INNER JOIN systems ON derivations.system_id = systems.id
WHERE builds.id = :build_id"
             #:cache? #t)))

       (let ((build-id
              (db-find-build-id db build-uuid)))
         (sqlite-bind-arguments
          statement
          #:build_id (db-find-build-id db build-uuid))

         (match (sqlite-step-and-reset statement)
           (#(system) system)
           (#f
            (error
             (simple-format
              #f
              "no system for build ~A (~A)"
              build-uuid
              build-id)))))))))

(define-method (datastore-list-builds-for-output
                (datastore <sqlite-datastore>)
                output)
  (call-with-time-tracking
   datastore
   "list_builds_for_output"
   (lambda ()
     (call-with-thread
      (slot-ref datastore 'reader-thread-pool)
      (lambda (db)
        (let ((statement
               (sqlite-prepare
                db
                "
SELECT uuid, derivations.name, priority, processed, canceled, result
FROM builds
INNER JOIN derivations
  ON builds.derivation_id = derivations.id
INNER JOIN derivation_outputs
  ON builds.derivation_id = derivation_outputs.derivation_id
LEFT JOIN build_results
  ON builds.id = build_results.build_id
WHERE derivation_outputs.output_id = :output_id"
                #:cache? #t)))

          (sqlite-bind-arguments
           statement
           #:output_id (db-output->output-id db output))

          (let ((result
                 (sqlite-map
                  (match-lambda
                    (#(uuid derivation priority processed canceled result)
                     `((uuid            . ,uuid)
                       (derivation      . ,derivation)
                       (priority        . ,priority)
                       (processed       . ,(cond
                                            ((= 0 processed) #f)
                                            ((= 1 processed) #t)
                                            (else (error "unknown value"))))
                       (canceled        . ,(cond
                                            ((= 0 canceled) #f)
                                            ((= 1 canceled) #t)
                                            (else (error "unknown value"))))
                       (result          . ,result))))
                  statement)))
            (sqlite-reset statement)

            result)))))))

(define-method (datastore-list-builds-for-output-and-system
                (datastore <sqlite-datastore>)
                .
                rest)
  (apply
   (lambda* (output system #:key include-canceled?)
     (call-with-thread/delay-logging
      (slot-ref datastore 'reader-thread-pool)
      (lambda (db)
        (let ((statement
               (sqlite-prepare
                db
                (string-append
                 "
SELECT uuid, derivations.name
FROM builds
INNER JOIN derivation_outputs
  ON builds.derivation_id = derivation_outputs.derivation_id
INNER JOIN derivations
  ON builds.derivation_id = derivations.id
WHERE derivation_outputs.output_id = :output_id
  AND derivations.system_id = :system_id"
                 (if include-canceled?
                     ""
                     "
  AND builds.canceled = 0"))
                #:cache? #t)))

          (sqlite-bind-arguments
           statement
           #:output_id (db-output->output-id db output)
           #:system_id (db-system->system-id db system))

          (let ((result
                 (sqlite-map
                  (match-lambda
                    (#(uuid derivation)
                     `((uuid            . ,uuid)
                       (derivation      . ,derivation))))
                  statement)))
            (sqlite-reset statement)

            result)))))
   rest))

(define-method (datastore-count-builds-for-derivation
                (datastore <sqlite-datastore>)
                .
                rest)
  (apply
   (lambda* (derivation #:key (include-canceled? #t))
     (call-with-thread/delay-logging
      (slot-ref datastore 'reader-thread-pool)
      (lambda (db)
        (let ((statement
               (sqlite-prepare
                db
                (string-append
                 "
SELECT COUNT(*)
FROM builds
INNER JOIN derivations
  ON builds.derivation_id = derivations.id
WHERE derivations.name = :derivation"
                 (if include-canceled?
                     ""
                     "
  AND canceled = 0"))
                #:cache? #t)))

          (sqlite-bind-arguments
           statement
           #:derivation derivation)

          (match (sqlite-step-and-reset statement)
            (#(x) x))))))
   rest))

(define-method (datastore-update
                (datastore <sqlite-datastore>))
  (run-sqitch
   (slot-ref datastore 'database-file))

  #t)

(define-method (datastore-count-setup-failures
                (datastore <sqlite-datastore>))
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT agent_id, failure_reason, COUNT(*)
FROM setup_failures
GROUP BY agent_id, failure_reason"
             #:cache? #t)))

       (let ((result
              (sqlite-map
               (match-lambda
                 (#(agent_id failure_reason count)
                  (cons (list agent_id failure_reason) count)))
               statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-list-setup-failures-for-build
                (datastore <sqlite-datastore>)
                build-uuid)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT id, agent_id, failure_reason
FROM setup_failures
WHERE build_id = :build_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:build_id (db-find-build-id db build-uuid))

       (let ((result (sqlite-map
                      (match-lambda
                        (#(id agent-id failure-reason)
                         `((id  . ,id)
                           (agent-id . ,agent-id)
                           (failure-reason . ,failure-reason))))
                      statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-fetch-setup-failures
                (datastore <sqlite-datastore>)
                .
                args)
  (apply
   (lambda* (#:key agent-id build-uuid failure-reason)
     (call-with-thread
      (slot-ref datastore 'reader-thread-pool)
      (lambda (db)
        (let ((statement
               (sqlite-prepare
                db
                (string-append
                 "
SELECT setup_failures.id, builds.uuid, agent_id, failure_reason
FROM setup_failures
INNER JOIN builds
  ON builds.id = setup_failures.build_id
WHERE builds.processed = 0
  AND builds.canceled = 0
  AND builds.id NOT IN (
    SELECT build_id FROM allocated_builds
  )"
                 (if agent-id
                     "
  AND agent_id = :agent_id"
                     "")
                 (if build-uuid
                     "
  AND setup_failures.build_id = :build_id"
                     "")
                 (if failure-reason
                     "
  AND setup_failures.failure_reason = :failure_reason"
                     ""))
                #:cache? #t)))

          (when (or agent-id build-uuid failure-reason)
            (apply
             sqlite-bind-arguments
             `(,statement
               ,@(if agent-id
                     (list #:agent_id agent-id)
                     '())
               ,@(if build-uuid
                     (list #:build_id (db-find-build-id db build-uuid))
                     '())
               ,@(if failure-reason
                     (list #:failure_reason failure-reason)
                     '()))))

          (let ((result (sqlite-fold
                         (lambda (row result)
                           (match row
                             (#(id build-id agent-id failure-reason)
                              (let ((failures-for-build-id
                                     (or (hash-ref result build-id)
                                         '())))
                                (hash-set!
                                 result
                                 build-id
                                 (cons `((id  . ,id)
                                         (agent-id . ,agent-id)
                                         (failure-reason . ,failure-reason))
                                       failures-for-build-id)))))
                           result)
                         (make-hash-table)
                         statement)))
            (sqlite-reset statement)

            result)))))
   args))

(define-method (datastore-clear-setup-failures
                (datastore <sqlite-datastore>)
                .
                args)
  (define* (delete-from-related db table #:key agent-id build-uuid failure-reason)
    (let* ((criteria
            (filter
             identity
             (list
              (if agent-id
                  "agent_id = :agent_id"
                  #f)
              (if build-uuid
                  "build_id = :build_id"
                  #f)
              (if build-uuid
                  "failure_reason = :failure_reason"
                  #f))))
           (statement
            (sqlite-prepare
             db
             (string-append
              "
DELETE FROM " table "
WHERE setup_failure_id IN (
  SELECT id
  FROM setup_failures" (match criteria
            (() "")
            ((single)
             (string-append
              "
WHERE " single))
            ((first . rest)
             (string-append
              "
WHERE " first " AND " (string-join rest " AND ")))) "
)"))))

      (unless (null? criteria)
        (apply
         sqlite-bind-arguments
         `(,statement
           ,@(if agent-id
                 (list #:agent_id agent-id)
                 '())
           ,@(if build-uuid
                 (list #:build_id (db-find-build-id db build-uuid))
                 '())
           ,@(if failure-reason
                 (list #:failure_reason failure-reason)
                 '()))))

      (sqlite-fold
       (const #f)
       #f
       statement)
      (sqlite-reset statement)))

  (define* (update-metrics db #:key agent-id build-uuid failure-reason)
    (let* ((criteria
            (filter
             identity
             (list
              (if agent-id
                  "agent_id = :agent_id"
                  #f)
              (if build-uuid
                  "build_id = :build_id"
                  #f)
              (if failure-reason
                  "failure_reason = :failure_reason"
                  #f))))
           (statement
            (sqlite-prepare
             db
             (string-append
              "
SELECT agent_id, failure_reason, COUNT(*)
FROM setup_failures "
              (match criteria
                (() "")
                ((single)
                 (string-append
                  "
WHERE " single))
                ((first . rest)
                 (string-append
                  "
WHERE " first " AND " (string-join rest " AND ")))) "
GROUP BY 1, 2")
             #:cache? #t)))

      (apply
       sqlite-bind-arguments
       `(,statement
         ,@(if agent-id
               (list #:agent_id agent-id)
               '())
         ,@(if build-uuid
               (list #:build_id (db-find-build-id db build-uuid))
               '())
         ,@(if failure-reason
               (list #:failure_reason failure-reason)
               '())))

      (sqlite-fold
       (lambda (row _)
         (match row
           (#(agent_id failure_reason count)
            (unless (= count 0)
              (metric-set
               (metrics-registry-fetch-metric
                (slot-ref datastore 'metrics-registry)
                "setup_failures_total")
               0
               #:label-values `((agent_id . ,agent_id)
                                (reason   . ,failure_reason))))))
         #f)
       #f
       statement)
      (sqlite-reset statement)))

  (apply
   (lambda* (#:key agent-id build-uuid failure-reason)
     (call-with-writer-thread
      datastore
      (lambda (db)
        (delete-from-related
         db
         "setup_failure_missing_inputs"
         #:agent-id agent-id
         #:build-uuid build-uuid)

        (update-metrics db
                        #:agent-id agent-id
                        #:build-uuid build-uuid
                        #:failure-reason failure-reason)

        (let* ((criteria
                (filter
                 identity
                 (list
                  (if agent-id
                     "agent_id = :agent_id"
                     #f)
                  (if build-uuid
                     "build_id = :build_id"
                     #f)
                  (if failure-reason
                     "failure_reason = :failure_reason"
                     #f))))
               (statement
                (sqlite-prepare
                 db
                 (string-append
                  "
DELETE FROM setup_failures"
                  (match criteria
                    (() "")
                    ((single)
                     (string-append
                      "
WHERE " single))
                    ((first . rest)
                     (string-append
                      "
WHERE " first " AND " (string-join rest " AND ")))))
                 #:cache? #t)))

          (unless (null? criteria)
            (apply
             sqlite-bind-arguments
             `(,statement
               ,@(if agent-id
                     (list #:agent_id agent-id)
                     '())
               ,@(if build-uuid
                     (list #:build_id (db-find-build-id db build-uuid))
                     '())
               ,@(if failure-reason
                     (list #:failure_reason failure-reason)
                     '()))))

          (let ((result (sqlite-fold
                         (lambda (row result)
                           (+ 1 result))
                         0
                         statement)))
            (sqlite-reset statement)

            result)))))
   args))

(define-method (datastore-list-processed-builds
                (datastore <sqlite-datastore>))
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT uuid, derivations.name, priority
FROM builds
INNER JOIN derivations
  ON builds.derivation_id = derivations.id
WHERE processed = 1"
             #:cache? #t)))

       (let ((builds (sqlite-map
                      (match-lambda
                        (#(uuid derivation_name priority)
                         `((uuid            . ,uuid)
                           (derivation-name . ,derivation_name)
                           (priority        . ,priority))))
                      statement)))
         (sqlite-reset statement)

         builds)))))

(define-method (datastore-list-unprocessed-builds
                (datastore <sqlite-datastore>))
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT uuid, derivations.name, priority
FROM builds
INNER JOIN derivations
  ON builds.derivation_id = derivations.id
WHERE processed = 0
  AND canceled = 0
  AND (
    deferred_until IS NULL
    OR
    deferred_until < datetime('now')
  )
  AND builds.id NOT IN (
    SELECT build_id FROM allocated_builds
  )
ORDER BY priority DESC"
             #:cache? #t)))

       (let ((builds (sqlite-map
                      (match-lambda
                        (#(uuid derivation_name priority)
                         `((uuid            . ,uuid)
                           (derivation-name . ,derivation_name)
                           (priority        . ,priority))))
                      statement)))
         (sqlite-reset statement)

         builds)))))

(define-method (datastore-find-deferred-build
                (datastore <sqlite-datastore>)
                select?)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT uuid, derivations.name, priority, created_at, deferred_until
FROM builds
INNER JOIN derivations
  ON builds.derivation_id = derivations.id
WHERE processed = 0
  AND canceled = 0
  AND deferred_until IS NOT NULL
ORDER BY deferred_until ASC"
             #:cache? #t)))

       (let loop ((row (sqlite-step statement)))
         (match row
           (#(uuid derivation_name priority created_at deferred_until)
            (let ((res
                   (select?
                    `((uuid            . ,uuid)
                      (derivation-name . ,derivation_name)
                      (priority        . ,priority)
                      (created-at      . ,(if (string? created_at)
                                              (string->date created_at
                                                            "~Y-~m-~d ~H:~M:~S")
                                              #f))
                      (deferred-until . ,(if (string? deferred_until)
                                             (string->date deferred_until
                                                           "~Y-~m-~d ~H:~M:~S")
                                             #f))))))
              (if res
                  res
                  (loop (sqlite-step statement)))))
           (#f #f)))))))

(define-method (datastore-fetch-prioritised-unprocessed-builds
                (datastore <sqlite-datastore>))
  (define (fetch-prioritised-unprocessed-builds db)
    (let ((statement
           (sqlite-prepare
            db
            "
SELECT builds.uuid, systems.system
FROM unprocessed_builds_with_derived_priorities
INNER JOIN builds ON build_id = builds.id
INNER JOIN derivations ON builds.derivation_id = derivations.id
INNER JOIN systems ON derivations.system_id = systems.id
WHERE all_inputs_built = 1
  AND NOT EXISTS (
    SELECT 1
    FROM allocated_builds
    WHERE unprocessed_builds_with_derived_priorities.build_id =
          allocated_builds.build_id
) ORDER BY derived_priority ASC"
            #:cache? #t)))

      (let ((result (sqlite-fold cons '() statement)))
        (sqlite-reset statement)

        result)))

  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   fetch-prioritised-unprocessed-builds))

(define-method (datastore-unprocessed-builds-stats
                (datastore <sqlite-datastore>))
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT system, COUNT(*)
FROM unprocessed_builds_with_derived_priorities
INNER JOIN builds
  ON unprocessed_builds_with_derived_priorities.build_id = builds.id
INNER JOIN derivations
  ON builds.derivation_id = derivations.id
INNER JOIN systems ON derivations.system_id = systems.id
WHERE all_inputs_built = 1
GROUP BY 1"
             #:cache? #t)))

       (let ((result
              (sqlite-map
               identity
               statement)))
         (sqlite-reset statement)
         result)))))

(define-method (datastore-insert-unprocessed-hook-event
                (datastore <sqlite-datastore>)
                event
                arguments)
  (call-with-writer-thread/delay-logging
   datastore
   (lambda (db)
     (insert-unprocessed-hook-event db
                                    event
                                    arguments))))

(define (insert-unprocessed-hook-event
         db
         event
         arguments)
  (let ((statement
         (sqlite-prepare
          db
          "
INSERT INTO unprocessed_hook_events (event, arguments)
VALUES (:event, :arguments)"
          #:cache? #t)))

    (sqlite-bind-arguments statement
                           #:event event
                           #:arguments
                           (call-with-output-string
                             (lambda (port)
                               (write arguments port))))

    (sqlite-step-and-reset statement))
  #t)

(define-method (datastore-count-unprocessed-hook-events
                (datastore <sqlite-datastore>))
  (call-with-thread/delay-logging
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT event, COUNT(*) FROM unprocessed_hook_events GROUP BY event"
             #:cache? #t)))

       (let ((counts (sqlite-map
                      (match-lambda
                        (#(event count)
                         `((event . ,event)
                           (count . ,count))))
                      statement)))
         (sqlite-reset statement)

         counts)))))

(define-method (datastore-list-unprocessed-hook-events
                (datastore <sqlite-datastore>)
                event
                limit)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT id, arguments
FROM unprocessed_hook_events
WHERE event = :event
LIMIT :limit"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:event (symbol->string event)
        #:limit limit)

       (let ((events (sqlite-map
                      (match-lambda
                        (#(id arguments)
                         (list id
                               (call-with-input-string arguments
                                 (lambda (port)
                                   (read port))))))
                      statement)))
         (sqlite-reset statement)

         events)))))

(define-method (datastore-find-unprocessed-hook-event
                (datastore <sqlite-datastore>)
                id)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT event, arguments
FROM unprocessed_hook_events
WHERE id = :id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:id id)

       (match (sqlite-step-and-reset statement)
         (#f #f)
         (#(event arguments)
          (list (string->symbol event)
                (call-with-input-string arguments
                  (lambda (port)
                    (read port))))))))))

(define-method (datastore-unprocessed-hook-event-exists?
                (datastore <sqlite-datastore>)
                event
                arguments)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT 1
FROM unprocessed_hook_events
WHERE event = :event AND arguments = :arguments"
             #:cache? #t)))

       (sqlite-bind-arguments statement
                              #:event event
                              #:arguments
                              (call-with-output-string
                                (lambda (port)
                                  (write arguments port))))

       (match (sqlite-step-and-reset statement)
         (#f #f)
         (_ #t))))))

(define-method (datastore-delete-unprocessed-hook-event
                (datastore <sqlite-datastore>)
                id)
  (call-with-writer-thread
   datastore
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
DELETE FROM unprocessed_hook_events WHERE id = :id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:id id)

       (sqlite-step-and-reset statement)))
   #:priority 'high)
  #t)

(define-method (datastore-count-allocated-builds
                (datastore <sqlite-datastore>))
  (call-with-thread/delay-logging
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT agent_id, COUNT(*) FROM allocated_builds GROUP BY agent_id"
             #:cache? #t)))

       (let ((result
              (sqlite-map
               (match-lambda
                 (#(agent_id count)
                  (cons agent_id count)))
               statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-agent-requested-systems
                (datastore <sqlite-datastore>)
                agent-id)
  (call-with-thread/delay-logging
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT system_id
FROM build_allocation_agent_requested_systems
WHERE agent_id = :agent_id
ORDER BY system_id ASC"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:agent_id agent-id)

       (let ((result
              (sqlite-map
               (match-lambda
                 (#(system-id)
                  (db-system-id->system db system-id)))
               statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-update-agent-requested-systems
                (datastore <sqlite-datastore>)
                agent-id
                systems)
  (define update-not-needed?
    (equal? (sort systems
                  string<?)
            (datastore-agent-requested-systems
             datastore
             agent-id)))

  (if update-not-needed?
      #f
      (datastore-call-with-transaction
       datastore
       (lambda (db)
         (sqlite-exec
          db
          (simple-format
           #f
           "
DELETE FROM build_allocation_agent_requested_systems
WHERE agent_id = '~A'"
           agent-id))

         (sqlite-exec
          db
          (string-append
           "
INSERT INTO build_allocation_agent_requested_systems (agent_id, system_id) VALUES "
           (string-join
            (map (lambda (system)
                   (simple-format
                    #f
                    "('~A', ~A)"
                    agent-id
                    (or
                     (db-system->system-id db system)
                     (db-insert-system db system))))
                 systems)
            ", ")
           ";"))

         #t))))

(define-method (datastore-fetch-build-to-allocate
                (datastore <sqlite-datastore>)
                build-id)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT builds.uuid, derivations.id, derivations.name,
       unprocessed_builds_with_derived_priorities.derived_priority
FROM builds
INNER JOIN derivations
  ON builds.derivation_id = derivations.id
LEFT JOIN unprocessed_builds_with_derived_priorities
  ON unprocessed_builds_with_derived_priorities.build_id = builds.id
WHERE builds.uuid = :uuid
  AND builds.processed = 0
  AND builds.canceled = 0
  AND builds.id NOT IN (SELECT build_id FROM allocated_builds)"
             #:cache? #t)))
       (sqlite-bind-arguments
        statement
        #:uuid build-id)

       (sqlite-step-and-reset statement)))))

(define-method (datastore-check-if-derivation-conflicts?
                (datastore <sqlite-datastore>)
                agent-id
                derivation-id)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT 1
FROM derivation_outputs AS build_derivation_outputs
INNER JOIN allocated_builds
  ON allocated_builds.agent_id = :agent_id
INNER JOIN builds AS allocated_build_details
  ON allocated_build_details.id = allocated_builds.build_id
INNER JOIN derivation_outputs AS allocated_builds_derivation_outputs
  ON allocated_build_details.derivation_id =
     allocated_builds_derivation_outputs.derivation_id
WHERE build_derivation_outputs.derivation_id = :derivation_id
  AND build_derivation_outputs.output_id =
      allocated_builds_derivation_outputs.output_id"
             #:cache? #t)))

       (sqlite-bind-arguments statement
                              #:agent_id agent-id
                              #:derivation_id derivation-id)

       (->bool (sqlite-step-and-reset statement))))))

(define-method (datastore-insert-to-allocated-builds
                (datastore <sqlite-datastore>)
                agent-id
                build-uuid)
  (call-with-writer-thread
   datastore
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
INSERT INTO allocated_builds (build_id, agent_id)
  VALUES (:build_id, :agent_id)"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:build_id (db-find-build-id db build-uuid)
        #:agent_id agent-id)

       (sqlite-step-and-reset statement))))
  #t)

(define-method (datastore-update-allocated-build-submit-outputs
                (datastore <sqlite-datastore>)
                build-uuid
                submit-outputs?)
  (call-with-writer-thread
   datastore
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
UPDATE allocated_builds
SET submit_outputs = :submit_outputs
WHERE build_id = :build_id"
             #:cache? #t)))
       (sqlite-bind-arguments
        statement
        #:build_id (db-find-build-id db build-uuid)
        #:submit_outputs (if submit-outputs? 1 0))

       (sqlite-step-and-reset statement))))
  #t)

(define-method (datastore-list-agent-builds
                (datastore <sqlite-datastore>)
                agent-id)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT builds.uuid, derivations.name,
       unprocessed_builds_with_derived_priorities.derived_priority,
       builds.canceled, allocated_builds.submit_outputs
FROM builds
INNER JOIN derivations
  ON builds.derivation_id = derivations.id
INNER JOIN allocated_builds
  ON builds.id = allocated_builds.build_id
LEFT JOIN unprocessed_builds_with_derived_priorities
  ON unprocessed_builds_with_derived_priorities.build_id = builds.id
WHERE allocated_builds.agent_id = :agent_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:agent_id agent-id)

       (let ((builds (sqlite-map
                      (match-lambda
                        (#(uuid derivation_name derived_priority canceled
                                submit_outputs)
                         `((uuid             . ,uuid)
                           (derivation_name  . ,derivation_name)
                           (derived_priority . ,derived_priority)
                           (canceled         . ,(= 1 canceled))
                           (submit_outputs   . ,(cond
                                                 ((not submit_outputs)
                                                  'null)
                                                 (else
                                                  (= 1 submit_outputs)))))))
                      statement)))
         (sqlite-reset statement)

         builds)))))

(define-method (datastore-agent-for-build
                (datastore <sqlite-datastore>)
                build-uuid)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT agent_id
FROM allocated_builds
WHERE allocated_builds.build_id = :build_id
UNION SELECT agent_id
FROM build_results
WHERE build_results.build_id = :build_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:build_id (db-find-build-id db build-uuid))

       (match (sqlite-step-and-reset statement)
         (#(agent-id) agent-id)
         (#f #f))))))

(define* (db-open database
                  #:key (write? #t))
  (define flags
    (cons
     (if write?
         SQLITE_OPEN_READWRITE
         SQLITE_OPEN_READONLY)
     (list SQLITE_OPEN_NOMUTEX
           SQLITE_OPEN_URI)))

  (unless (file-exists? database)
    (run-sqitch database))

  (sqlite-open database (apply logior flags)))

(define (run-sqitch database-file)
  (let ((command
         (list (%config 'sqitch)
               "deploy"
               "--db-client" (%config 'sqitch-sqlite)
               ;; if sqitch.conf exists (which it should when developing),
               ;; just use the current directory as the chdir value. Otherwise
               ;; use the directory which should contain the right files after
               ;; installation.
               "--chdir" (if (file-exists? "sqitch.conf")
                             (getcwd)
                             (string-append (dirname (%config 'sqitch-plan))
                                            "/sqlite"))
               "--plan-file" (%config 'sqitch-plan)
               "--registry" (string-append
                             (canonicalize-path
                              (dirname database-file))
                             "/"
                             (basename
                              (if (string-suffix? ".db" database-file)
                                  (string-drop-right database-file 3)
                                  database-file))
                             "_sqitch_registry.db")
               (string-append "db:sqlite:" database-file))))

    (simple-format/safe #t "running command: ~A\n"
                        (string-join command))
    (let ((pid (spawn (%config 'sqitch) command)))
      (unless (zero? (cdr (waitpid pid)))
        (simple-format/safe
         (current-error-port)
         "error: sqitch command failed\n")
        (exit 1)))))

(define (changes-count db)
  (let ((statement
         (sqlite-prepare
          db
          "SELECT changes();"
          #:cache? #t)))

    (vector-ref (sqlite-step-and-reset statement)
                0)))

(define (last-insert-rowid db)
  (let ((statement
         (sqlite-prepare
          db
          "SELECT last_insert_rowid();"
          #:cache? #t)))

    (vector-ref (sqlite-step-and-reset statement)
                0)))

(define (select-derivation-outputs db derivation-name)
  (let ((statement
         (sqlite-prepare
          db
          "
SELECT derivation_outputs.name, derivation_outputs.id
FROM derivation_outputs
INNER JOIN derivations ON derivation_outputs.derivation_id = derivations.id
WHERE derivations.name = :derivation_name"
          #:cache? #t)))

    (sqlite-bind-arguments
     statement
     #:derivation_name derivation-name)

    (let ((outputs (sqlite-map
                    (match-lambda
                      (#(name output-id)
                       (cons name output-id)))
                    statement)))
      (sqlite-reset statement)

      (if (null? outputs)
          #f
          outputs))))

(define (db-find-derivation-id db name)
  (let ((statement
         (sqlite-prepare
          db
          "
SELECT id FROM derivations WHERE name = :name"
          #:cache? #t)))

    (sqlite-bind-arguments
     statement
     #:name name)

    (match (sqlite-step-and-reset statement)
      (#f #f)
      (#(id) id))))

(define (db-find-derivation db name)
  (let ((statement
         (sqlite-prepare
          db
          "
SELECT systems.system, fixed_output
FROM derivations
INNER JOIN systems
  ON systems.id = derivations.system_id
WHERE name = :name"
          #:cache? #t)))

    (sqlite-bind-arguments
     statement
     #:name name)

    (match (sqlite-step-and-reset statement)
      (#f #f)
      (#(system fixed_output)
       `((system        . ,system)
         (fixed-output? . ,(cond
                            ((= fixed_output 0) #f)
                            ((= fixed_output 1) #t)
                            (else fixed_output))))))))

(define-method (datastore-find-derivation
                (datastore <sqlite-datastore>)
                name)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (db-find-derivation db name))))

(define-method (datastore-find-derivation-outputs
                (datastore <sqlite-datastore>)
                derivation-name)
  (call-with-thread/delay-logging
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT name, outputs.output
FROM derivation_outputs
INNER JOIN outputs ON derivation_outputs.output_id = outputs.id
WHERE derivation_id = :derivation_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:derivation_id (db-find-derivation-id db derivation-name))

       (let ((result
              (sqlite-map
               (match-lambda
                 (#(name output)
                  `((name   . ,name)
                    (output . ,output))))
               statement)))
         (sqlite-reset statement)

         (if (null? result)
             #f
             result))))))

(define-method (datastore-find-derivation-output-details
                (datastore <sqlite-datastore>)
                derivation-name)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT outputs.output,
       derivation_outputs.name,
       derivation_output_details.hash_algorithm,
       derivation_output_details.hash,
       derivation_output_details.recursive
FROM derivation_outputs
INNER JOIN outputs
  ON derivation_outputs.output_id = outputs.id
INNER JOIN derivation_output_details
  ON derivation_output_details.derivation_output_id = derivation_outputs.id
WHERE derivation_id = :derivation_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:derivation_id (db-find-derivation-id db derivation-name))

       (let ((result
              (sqlite-map
               (match-lambda
                 (#(output name hash-algorithm hash recursive)
                  `((output . ,output)
                    (name   . ,name)
                    (hash-algorithm . ,hash-algorithm)
                    (hash . ,hash)
                    (recursive? . ,(= 1 recursive)))))
               statement)))
         (sqlite-reset statement)

         (if (null? result)
             #f
             result))))))

(define-method (datastore-list-unbuilt-derivation-outputs
                (datastore <sqlite-datastore>)
                derivation-name)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT derivation_outputs.name, outputs.output
FROM derivation_outputs
INNER JOIN outputs
  ON derivation_outputs.output_id = outputs.id
INNER JOIN unbuilt_outputs
  ON derivation_outputs.output_id = unbuilt_outputs.output_id
WHERE derivation_id = :derivation_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:derivation_id (db-find-derivation-id db derivation-name))

       (let ((result
              (sqlite-map
               (match-lambda
                 (#(name output)
                  `((name   . ,name)
                    (output . ,output))))
               statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-list-build-outputs
                (datastore <sqlite-datastore>)
                build-uuid)
  (call-with-thread/delay-logging
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT name, outputs.output, hash, size, store_references
FROM builds
INNER JOIN derivation_outputs
  ON builds.derivation_id = derivation_outputs.derivation_id
INNER JOIN outputs
  ON derivation_outputs.output_id = outputs.id
LEFT JOIN output_metadata
  ON output_metadata.derivation_output_id = derivation_outputs.id
 AND output_metadata.build_id = builds.id
WHERE builds.id = :build_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:build_id (db-find-build-id db build-uuid))

       (let ((result
              (sqlite-map
               (match-lambda
                 (#(name output hash size store_references)
                  `((name       . ,name)
                    (output     . ,output)
                    (hash       . ,hash)
                    (size       . ,size)
                    (references . ,(if (and store_references
                                            (not (string-null? store_references)))
                                       (list->vector
                                        (string-split store_references
                                                      #\space))
                                       #())))))
               statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-find-derivation-system
                (datastore <sqlite-datastore>)
                derivation-name)
  (call-with-thread/delay-logging
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT systems.system
FROM derivations
INNER JOIN systems ON systems.id = derivations.system_id
WHERE name = :name"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:name derivation-name)

       (match (sqlite-step-and-reset statement)
         (#f #f)
         (#(system) system))))))

(define-method (datastore-find-derivation-inputs
                (datastore <sqlite-datastore>)
                derivation-name)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT output_derivations.name,
       derivation_outputs.name,
       outputs.output
FROM derivations
INNER JOIN derivation_inputs
  ON derivation_inputs.derivation_id = derivations.id
INNER JOIN derivation_outputs
  ON derivation_inputs.derivation_output_id = derivation_outputs.id
INNER JOIN derivations AS output_derivations
  ON output_derivations.id = derivation_outputs.derivation_id
INNER JOIN outputs
  ON derivation_outputs.output_id = outputs.id
WHERE derivations.id = :derivation_id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:derivation_id (db-find-derivation-id db derivation-name))

       (let ((result
              (sqlite-map
               (match-lambda
                 (#(derivation output-name output)
                  `((derivation  . ,derivation)
                    (output_name . ,output-name)
                    (output      . ,output))))
               statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-find-recursive-derivation-input-outputs
                (datastore <sqlite-datastore>)
                derivation-name)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
WITH RECURSIVE related_derivations(id) AS (
  VALUES(:derivation_id)
UNION
  SELECT derivation_outputs.derivation_id
  FROM related_derivations
  INNER JOIN derivation_inputs
    ON related_derivations.id = derivation_inputs.derivation_id
  INNER JOIN derivation_outputs
    ON derivation_inputs.derivation_output_id = derivation_outputs.id
)
SELECT outputs.output
FROM related_derivations
INNER JOIN derivation_outputs
  ON related_derivations.id = derivation_outputs.derivation_id
INNER JOIN outputs
  ON derivation_outputs.output_id = outputs.id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:derivation_id (db-find-derivation-id db derivation-name))

       (let ((result
              (sqlite-map
               (match-lambda
                 (#(output) output))
               statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-find-derivation-for-output
                (datastore <sqlite-datastore>)
                start-derivation-name
                output)
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
WITH RECURSIVE related_derivations(id) AS (
  VALUES(:derivation_id)
UNION
  SELECT derivation_outputs.derivation_id
  FROM derivation_outputs
  INNER JOIN derivation_inputs
    ON derivation_outputs.id = derivation_inputs.derivation_output_id
  INNER JOIN related_derivations
    ON related_derivations.id = derivation_inputs.derivation_id
)
SELECT derivations.name
FROM related_derivations
INNER JOIN derivations
  ON derivations.id = related_derivations.id
INNER JOIN derivation_outputs
  ON related_derivations.id = derivation_outputs.derivation_id
WHERE derivation_outputs.output_id = :output_id
"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:derivation_id (db-find-derivation-id db start-derivation-name)
        #:output_id (db-output->output-id db output))

       (match (sqlite-step-and-reset statement)
         (#f #f)
         (#(derivation) derivation))))))

(define (db-insert-system db system)
  (let ((statement
         (sqlite-prepare
          db
          "
INSERT INTO systems (system) VALUES (:system)"
          #:cache? #t)))
    (sqlite-bind-arguments
     statement
     #:system system)

    (sqlite-step-and-reset statement)
    (last-insert-rowid db)))

(define (db-system->system-id db system)
  (let ((statement
         (sqlite-prepare
          db
          "
SELECT id FROM systems WHERE system = :system"
          #:cache? #t)))
    (sqlite-bind-arguments
     statement
     #:system system)

    (match (sqlite-step-and-reset statement)
      (#f #f)
      (#(id) id))))

(define (db-system-id->system db system-id)
  (let ((statement
         (sqlite-prepare
          db
          "
SELECT system FROM systems WHERE id = :id"
          #:cache? #t)))
    (sqlite-bind-arguments
     statement
     #:id system-id)

    (match (sqlite-step-and-reset statement)
      (#f #f)
      (#(id) id))))

(define (insert-derivation-and-return-outputs db derivation)
  (define derivation-name
    (derivation-file-name derivation))

  (define (insert-derivation)
    (let ((statement
           (sqlite-prepare
            db
            "
INSERT INTO derivations (name, system_id, fixed_output)
  VALUES (:name, :system_id, :fixed_output)"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:name derivation-name
       #:system_id
       (let ((system (derivation-system derivation)))
         (or
          (db-system->system-id db system)
          (db-insert-system db system)))
       #:fixed_output (if (fixed-output-derivation? derivation) 1 0))

      (sqlite-step-and-reset statement)

      (last-insert-rowid db)))

  (let ((derivation-details
         (db-find-derivation db derivation-name)))
    (if derivation-details
        (begin
          (let ((derivation-outputs
                 (select-derivation-outputs db derivation-name)))

            derivation-outputs))
        (let ((derivation-id (insert-derivation)))
          (call-with-delay-logging
           insert-derivation-inputs
           #:args (list
                   db
                   derivation-id
                   (derivation-inputs derivation)))

          (let ((derivation-outputs
                 (call-with-delay-logging
                  insert-derivation-outputs
                  #:args (list
                          db
                          derivation-id
                          (derivation-outputs derivation)))))
            derivation-outputs)))))

(define (insert-derivation-inputs db derivation-id derivation-inputs)
  (unless (null? derivation-inputs)
    (let ((derivation-output-ids
           (append-map
            (lambda (derivation-input)
              (let* ((drv-or-outputs
                      (derivation-input-derivation derivation-input))
                     (output-ids-by-name
                      (if (derivation? drv-or-outputs)
                          (call-with-delay-logging
                           insert-derivation-and-return-outputs
                           #:args (list
                                   db
                                   drv-or-outputs))
                          drv-or-outputs)))
                (map
                 (lambda (output-name)
                   (assoc-ref output-ids-by-name output-name))
                 (derivation-input-sub-derivations derivation-input))))
            derivation-inputs)))
      (let ((statement
             (sqlite-prepare
              db
              "
INSERT INTO derivation_inputs (derivation_id, derivation_output_id)
VALUES (:derivation_id, :derivation_output_id)"
              #:cache? #t)))
        (for-each (lambda (derivation-output-id)
                    (sqlite-bind-arguments
                     statement
                     #:derivation_id derivation-id
                     #:derivation_output_id derivation-output-id)
                    (sqlite-step-and-reset statement))
                  derivation-output-ids)))))

(define (db-insert-output db output)
  (let ((statement
         (sqlite-prepare
          db
          "
INSERT INTO outputs (output) VALUES (:output)"
          #:cache? #t)))

    (sqlite-bind-arguments statement #:output output)

    (sqlite-step-and-reset statement)

    (last-insert-rowid db)))

(define (db-output->output-id db output)
  (let ((statement
         (sqlite-prepare
          db
          "
SELECT id FROM outputs WHERE output = :output"
          #:cache? #t)))

    (sqlite-bind-arguments statement #:output output)

    (match (sqlite-step-and-reset statement)
      (#f #f)
      (#(id) id))))

(define (insert-derivation-outputs db derivation-id derivation-outputs)
  (define output-has-successful-build?
    (let ((statement
           (sqlite-prepare
            db
            "
SELECT build_results.result
FROM derivation_outputs
INNER JOIN builds
  ON builds.derivation_id = derivation_outputs.derivation_id
INNER JOIN build_results
  ON builds.id = build_results.build_id
WHERE derivation_outputs.output_id = :output_id"
            #:cache? #t)))

      (lambda (output-id)
        (sqlite-bind-arguments statement
                               #:output_id output-id)

        (let* ((build-results
                (sqlite-map (match-lambda
                              (#(result) result))
                            statement))
               (result (if (member "success" build-results)
                           #t
                           #f)))
          (sqlite-reset statement)

          result))))

  (define insert-into-unbuilt-outputs
    (let ((statement
           (sqlite-prepare
            db
            "
INSERT OR IGNORE INTO unbuilt_outputs (output_id) VALUES (:output_id)"
            #:cache? #t)))
      (lambda (output-id)
        (sqlite-bind-arguments statement
                               #:output_id output-id)

        (sqlite-step-and-reset statement)
        #t)))

  (let ((derivation-outputs-with-ids
         (map (match-lambda
                ((name . derivation-output)
                 (let ((output
                        (derivation-output-path derivation-output)))
                   (cons name
                         (or
                          (db-output->output-id db output)
                          (db-insert-output db output))))))
              derivation-outputs))
        (statement
         (sqlite-prepare
          db
          "
INSERT INTO derivation_outputs (derivation_id, name, output_id)
  VALUES (:derivation_id, :name, :output_id)"
          #:cache? #t))

        (output-details-statement
         (sqlite-prepare
          db
          "
INSERT INTO derivation_output_details
  (derivation_output_id, hash_algorithm, hash, recursive)
VALUES (:derivation_output_id, :hash_algorithm, :hash, :recursive)"
          #:cache? #t)))

    (let ((result
           (map (match-lambda*
                  (((name . output-id) derivation-output)
                   (sqlite-bind-arguments
                    statement
                    #:derivation_id derivation-id
                    #:name name
                    #:output_id output-id)
                   (sqlite-step-and-reset statement)

                   (let ((derivation-output-id
                          (last-insert-rowid db)))
                     (sqlite-bind-arguments
                      output-details-statement
                      #:derivation_output_id derivation-output-id
                      #:hash_algorithm (and=> (derivation-output-hash-algo
                                               derivation-output)
                                              symbol->string)
                      #:hash (and=> (derivation-output-hash derivation-output)
                                    bytevector->base16-string)
                      #:recursive
                      (if (derivation-output-recursive? derivation-output)
                          1
                          0))

                     (sqlite-step-and-reset output-details-statement)

                     (cons name derivation-output-id))))
                derivation-outputs-with-ids
                (map cdr derivation-outputs))))

      (for-each (lambda (output-id)
                  (unless (output-has-successful-build? output-id)
                    (insert-into-unbuilt-outputs output-id)))
                (map cdr derivation-outputs-with-ids))

      result)))

(define-method (datastore-insert-build
                (datastore <sqlite-datastore>)
                .
                rest)
  (define (insert-build db drv-name uuid priority defer-until)
    (let ((statement
           (sqlite-prepare
            db
            "
INSERT INTO builds (uuid, derivation_id, priority, created_at, deferred_until)
VALUES (:uuid, :derivation_id, :priority, datetime('now'), :deferred_until)
RETURNING id"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:uuid uuid
       #:derivation_id (call-with-delay-logging
                        db-find-derivation-id
                        #:args (list db drv-name))
       #:priority priority
       #:deferred_until
       (and=> defer-until
              (lambda (date)
                (date->string date "~1 ~3"))))

      (match (sqlite-step-and-reset statement)
        (#(id) id))))

  (define (increment-builds-counts db system-id)
    (let ((statement
           (sqlite-prepare
            db
            "
UPDATE builds_counts
SET count = count + 1
WHERE system_id = :system_id
RETURNING count"
            #:cache? #t))
          (insert-statement
           (sqlite-prepare
            db
            "
INSERT INTO builds_counts (system_id, count) VALUES (:system_id, 1)"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:system_id system-id)

      (match (sqlite-step-and-reset statement)
        (#(count) #t)
        (#f
         (sqlite-bind-arguments
          insert-statement
          #:system_id system-id)

         (sqlite-step-and-reset insert-statement)

         #t))))

  (define (all-inputs-built? db build-id)
    (let ((statement
           (sqlite-prepare
            db
            "
SELECT 1
FROM derivation_inputs
INNER JOIN derivation_outputs
  ON derivation_inputs.derivation_output_id = derivation_outputs.id
INNER JOIN unbuilt_outputs
  ON unbuilt_outputs.output_id = derivation_outputs.output_id
INNER JOIN builds
  ON builds.derivation_id = derivation_inputs.derivation_id
WHERE builds.id = :build_id
LIMIT 1"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:build_id build-id)

      (match (sqlite-step-and-reset statement)
        (#f #t)
        (#(1) #f))))

  (define (insert-unprocessed-builds-with-derived-priorities-entry
           db
           build-id
           derived-priority
           all-inputs-built?)
    (let ((statement
           (sqlite-prepare
            db
            "
INSERT INTO unprocessed_builds_with_derived_priorities (build_id, derived_priority, all_inputs_built)
VALUES (:build_id, :derived_priority, :all_inputs_built)"
            #:cache? #t)))

      (sqlite-bind-arguments
       statement
       #:build_id build-id
       #:derived_priority derived-priority
       #:all_inputs_built (if all-inputs-built? 1 0))

      (sqlite-step-and-reset statement)))

  (apply
   (lambda* (uuid drv-name priority defer-until
                  #:key skip-updating-other-build-derived-priorities)
     (define system-id
       (call-with-thread
        (slot-ref datastore 'reader-thread-pool)
        (lambda (db)
          (db-system->system-id
           db
           (datastore-find-derivation-system datastore drv-name)))))

     (call-with-writer-thread/delay-logging
      datastore
      (lambda (db)
        (let* ((build-id (insert-build db drv-name uuid priority
                                       defer-until)))
          (increment-builds-counts db system-id)

          ;; TODO Split this out across transactions and make it eventually
          ;; consistent
          (let ((derived-priority  (max (or (call-with-delay-logging
                                             get-derived-priority
                                             #:args (list db build-id))
                                            priority)
                                        priority))
                (all-inputs-built? (all-inputs-built? db build-id)))

            (insert-unprocessed-builds-with-derived-priorities-entry
             db
             build-id
             derived-priority
             all-inputs-built?)

            (unless (or all-inputs-built?
                        skip-updating-other-build-derived-priorities)
              (call-with-delay-logging
               update-unprocessed-builds-with-higher-derived-priorities
               #:args
               (list db
                     build-id
                     derived-priority))))))
      #:priority 'low))
   rest)
  #t)

(define (insert-agent db uuid name description)
  (let ((statement
         (sqlite-prepare
          db
          "
INSERT INTO agents (id, name, description)
VALUES (:id, :name, :description)"
          #:cache? #t)))

    (sqlite-bind-arguments
     statement
     #:id uuid
     #:name name
     #:description description)

    (sqlite-step-and-reset statement)))

(define (insert-agent-password db uuid password)
  (let ((statement
         (sqlite-prepare
          db
          "
INSERT INTO agent_passwords (agent_id, password)
VALUES (:agent_id, :password)"
          #:cache? #t)))

    (sqlite-bind-arguments
     statement
     #:agent_id uuid
     #:password password)

    (sqlite-step-and-reset statement)))

(define-method (datastore-insert-background-job
                (datastore <sqlite-datastore>)
                type
                args)
  (call-with-writer-thread
   datastore
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
INSERT INTO background_jobs_queue (type, args)
VALUES (:type, :args)
RETURNING id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:type (symbol->string type)
        #:args (call-with-output-string
                 (lambda (port)
                   (write args port))))

       (match (sqlite-step-and-reset statement)
         (#(id)

          (metric-increment
           (metrics-registry-fetch-metric
            (slot-ref datastore 'metrics-registry)
            "coordinator_background_job_inserted_total")
           #:label-values `((name . ,type)))

          id))))))

(define-method (datastore-delete-background-job
                (datastore <sqlite-datastore>)
                id)
  (call-with-writer-thread
   datastore
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
DELETE FROM background_jobs_queue WHERE id = :id"
             #:cache? #t)))

       (sqlite-bind-arguments
        statement
        #:id id)

       (sqlite-step-and-reset statement))
     #t)
   #:priority 'high))

(define-method (datastore-select-background-jobs
                (datastore <sqlite-datastore>)
                .
                args)
  (apply
   (lambda* (type #:key (limit 1))
     (call-with-thread
      (slot-ref datastore 'reader-thread-pool)
      (lambda (db)
        (let ((statement
               (sqlite-prepare
                db
                "
SELECT id, args
FROM background_jobs_queue
WHERE type = :type
ORDER BY id ASC
LIMIT :limit"
                #:cache? #t)))

          (sqlite-bind-arguments
           statement
           #:type (symbol->string type)
           #:limit limit)

          (let ((result
                 (sqlite-map
                  (match-lambda
                    (#(id args)
                     `((id . ,id)
                       (args . ,(call-with-input-string args read)))))
                  statement)))
            (sqlite-reset statement)
            result)))))
   args))

(define-method (datastore-count-background-jobs
                (datastore <sqlite-datastore>))
  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (let ((statement
            (sqlite-prepare
             db
             "
SELECT type, COUNT(*)
FROM background_jobs_queue
GROUP BY type"
             #:cache? #t)))

       (let ((result
              (sqlite-map
               (match-lambda
                 (#(type count)
                  (cons type count)))
               statement)))
         (sqlite-reset statement)

         result)))))

(define-method (datastore-check-and-correct-unprocessed-builds-all-inputs-built
                (datastore <sqlite-datastore>)
                .
                args)
  (define entries-to-check
    (call-with-thread
     (slot-ref datastore 'reader-thread-pool)
     (lambda (db)
       (let ((statement
              (sqlite-prepare
               db
               "
SELECT build_id, builds.derivation_id
FROM unprocessed_builds_with_derived_priorities
INNER JOIN builds
  ON unprocessed_builds_with_derived_priorities.build_id = builds.id
INNER JOIN derivations
  ON builds.derivation_id = derivations.id
WHERE all_inputs_built = 0
  AND NOT EXISTS (
  SELECT 1
  FROM derivation_inputs
  INNER JOIN derivation_outputs
    ON derivation_inputs.derivation_output_id = derivation_outputs.id
  INNER JOIN unbuilt_outputs
    ON derivation_outputs.output_id = unbuilt_outputs.output_id
  WHERE derivation_inputs.derivation_id = derivations.id
);"
               #:cache? #t)))
         (let ((result (sqlite-map identity statement)))
           (sqlite-reset statement)
           result)))))

  (define (all-inputs-built? derivation-id)
    (call-with-thread
     (slot-ref datastore 'reader-thread-pool)
     (lambda (db)
       (let ((statement
              (sqlite-prepare
               db
               "
SELECT 1
FROM derivation_inputs
INNER JOIN derivation_outputs
  ON derivation_inputs.derivation_output_id = derivation_outputs.id
INNER JOIN unbuilt_outputs
  ON unbuilt_outputs.output_id = derivation_outputs.output_id
WHERE derivation_inputs.derivation_id = :derivation_id"
               #:cache? #t)))
         (sqlite-bind-arguments
          statement
          #:derivation_id derivation-id)

         (match (sqlite-step-and-reset statement)
           (#(1) #f)
           (#f #t))))))

  (define (update build-id)
    (call-with-writer-thread
     datastore
     (lambda (db)
       (let ((statement
              (sqlite-prepare
               db
               "
UPDATE unprocessed_builds_with_derived_priorities
SET all_inputs_built = 1
WHERE build_id = :build_id AND all_inputs_built = 0
RETURNING 1"
               #:cache? #t)))
         (sqlite-bind-arguments
          statement
          #:build_id build-id)

         ;; This is to cope with the check not being transactional, so we
         ;; might go to update a record which has just been changed to have
         ;; all_inputs_built = 1
         (match (sqlite-step-and-reset statement)
           (#(1) #t)
           (#f #f))))))

  (apply
   (lambda* (#:key (progress-reporter (const progress-reporter/silent)))
     (let ((reporter
            (progress-reporter (length entries-to-check))))
       (start-progress-reporter! reporter)
       (let loop ((entries entries-to-check)
                  (updated-count 0))
         (if (null? entries)
             (begin
               (stop-progress-reporter! reporter)
               updated-count)
             (match (car entries)
               (#(build-id derivation-id)
                (progress-reporter-report! reporter)
                (if (all-inputs-built? derivation-id)
                    (loop (cdr entries)
                          (+ updated-count
                             (if (update build-id)
                                 1
                                 0)))
                    (loop (cdr entries)
                          updated-count))))))))
   args))


(define-method (datastore/read-derivation-from-file
                (datastore <sqlite-datastore>)
                drv-file)
  (define outputs-cache
    (make-hash-table))

  (define derivation-cache
    (make-hash-table))

  (define (read-drv db file)
    (call-with-input-file file
      (lambda (port)
        (read-derivation
         port
         (lambda (file)
           ;; Try to do less by just returning the outputs from the database if
           ;; it's already there. Then the code to insert the derivation inputs
           ;; into the database can just use this data.
           (or (or (hash-ref outputs-cache file)
                   (let ((outputs
                          (select-derivation-outputs
                           db
                           file)))
                     (hash-set! outputs-cache file outputs)
                     outputs))
               (or (hash-ref derivation-cache file)
                   (let ((drv
                          (read-drv
                           db
                           file)))
                     (hash-set! derivation-cache file drv)
                     drv))))))))

  (call-with-thread
   (slot-ref datastore 'reader-thread-pool)
   (lambda (db)
     (read-drv db drv-file))))

