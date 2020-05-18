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

(define-module (guix-build-coordinator agent)
  #:use-module (srfi srfi-1)
  #:use-module (srfi srfi-11)
  #:use-module (ice-9 match)
  #:use-module (ice-9 exceptions)
  #:use-module (rnrs bytevectors)
  #:use-module (web http)
  #:use-module (guix store)
  #:use-module (guix derivations)
  #:use-module (guix base32)
  #:use-module (guix-build-coordinator utils)
  #:use-module (guix-build-coordinator agent-messaging http)
  #:export (run-agent))

(define (process-jobs-concurrently fetch-new-jobs
                                   process-job
                                   max-processes)
  (define processes
    (make-hash-table))

  (define (processes-count)
    (hash-count (const #t) processes))

  (define (wait-on-processes)
    (catch
      #t
      (lambda ()
        (match (waitpid WAIT_ANY WNOHANG)
          ((0 . status)
           ;; No process to wait for
           #f)
          ((pid . status)
           (hashv-remove! processes pid)
           (simple-format (current-error-port)
                          "pid ~A exited val ~A\n"
                          pid
                          (status:exit-val status))

           ;; Recurse, to check for other finished processes.
           (wait-on-processes)
           #t)))
      (lambda (key . args)
        (simple-format #t "wait-on-processes: ~A: ~A\n"
                       key args)
        #t)))

  (define (fork-and-process-job job-args)
    (match (primitive-fork)
      (0
       (dynamic-wind
         (const #t)
         (lambda ()
           ;; GC was disabled prior to forking to make it safer
           (gc-enable)
           (apply process-job job-args))
         (lambda ()
           (primitive-exit 127))))
      (pid
       (hashv-set! processes pid
                   (list (current-time) job-args))
       #t)))

  (while #t
    (when (> (processes-count) 0)
      (unless (wait-on-processes)
        (unless (eq? 0 (sleep 1))
          (exit 0))))
    (when (< (processes-count) max-processes)
      (match (fetch-new-jobs (- max-processes (processes-count)))
        (()
         ;; No new jobs available
         (sleep 30))
        ((jobs ...)
         (gc-disable)
         (for-each
          (lambda (job-args)
            (fork-and-process-job (list job-args)))
          jobs)
         (gc-enable))))))

(define (run-agent uuid coordinator-uri password
                   max-parallel-builds
                   derivation-substitute-urls
                   non-derivation-substitute-urls)
  (let ((initial-builds #f))

    (define (fetch-new-jobs count)
      (if initial-builds
          (let ((builds initial-builds))
            (set! initial-builds #f)
            builds)
          (let ((received-builds
                 (fetch-builds-for-agent coordinator-uri uuid password
                                         #:count count)))
            (simple-format #t "requested ~A builds, received ~A\n"
                           count (length received-builds))
            received-builds)))

    (define (process-job build)
      (simple-format #t "processing build: ~A\n"
                     (assoc-ref build "uuid"))
      (let ((derivation-name (assoc-ref build "derivation-name")))
        (simple-format #t "setting up to build: ~A\n"
                       derivation-name)
        (let ((pre-build-status (pre-build-process
                                 derivation-substitute-urls
                                 non-derivation-substitute-urls
                                 derivation-name)))
          (if (eq? (assq-ref pre-build-status 'result) 'success)
              (begin
                (simple-format #t "setup successful, building: ~A\n"
                               derivation-name)
                (let ((result (perform-build derivation-name)))
                  (and=> (derivation-log-file derivation-name)
                         (lambda (log-file)
                           (simple-format #t "uploading log file ~A\n"
                                          log-file)
                           (submit-log-file
                            coordinator-uri uuid password
                            (assoc-ref build "uuid")
                            log-file)))
                  ((if result
                       post-build-success
                       post-build-failure)
                   uuid coordinator-uri password
                   (assoc-ref build "uuid")
                   derivation-name)))
              (begin
                (simple-format #t "failure: ~A\n" pre-build-status)
                (report-setup-failure coordinator-uri uuid password
                                      (assoc-ref build "uuid")
                                      pre-build-status)))))
      (primitive-exit 0))

    (let ((details (submit-status coordinator-uri uuid password 'idle)))
      (let ((builds (vector->list (assoc-ref details "builds"))))
        (unless (null? builds)
          (set! initial-builds builds))))

    (process-jobs-concurrently fetch-new-jobs
                               process-job
                               max-parallel-builds)))

(define (pre-build-process derivation-substitute-urls
                           non-derivation-substitute-urls
                           derivation-name)
  (define (find-missing-inputs inputs)
    (let* ((output-paths
            (append-map derivation-input-output-paths inputs))
           (missing-paths
            (remove file-exists? output-paths))
           (path-substitutes
            (with-store store
              (set-build-options store #:substitute-urls
                                 non-derivation-substitute-urls)

              (map (lambda (file)
                     (and
                      (has-substiutes-no-cache? non-derivation-substitute-urls
                                                file)
                      (if (has-substitutes? store file)
                          #t
                          (begin
                            (simple-format
                             #t "warning: a substitute should be available for ~A, but the daemon claims it's not\n"
                             file)
                            #f))))
                   missing-paths))))

      (if (null? missing-paths)
          '()
          (if (member #f path-substitutes)
              (fold (lambda (file substitute-available? result)
                      (if substitute-available?
                          result
                          (cons file result)))
                    '()
                    missing-paths
                    path-substitutes)
              (begin
                (retry-on-error
                 (lambda ()
                   ;; Download the substitutes
                   (with-store store
                               (set-build-options store
                                                  #:substitute-urls
                                                  non-derivation-substitute-urls)

                               (build-things store missing-paths)))
                 #:times 6
                 #:delay 60)

                ;; Double check everything is actually present.
                (let ((missing-files (remove file-exists? output-paths)))
                  (if (null? missing-files)
                      '()
                      (begin
                        (simple-format
                         (current-error-port)
                         "error: failed to fetch substitutes for: ~A"
                         missing-files)

                        missing-files))))))))

  (define (delete-outputs derivation)
    (let* ((outputs (derivation-outputs derivation))
           (output-file-names
            (map derivation-output-path (map cdr outputs))))
      (if (any file-exists? output-file-names)
          (catch
            #t
            (lambda ()
              (with-store store
                (delete-paths store output-file-names))
              #t)
            (lambda (key args)
              (simple-format (current-error-port)
                             "error: delete-outputs: ~A ~A\n"
                             key args)
              #f))
          #t)))

  (let ((derivation
         (if (file-exists? derivation-name)
             (read-derivation-from-file derivation-name)
             (begin (retry-on-error
                     (lambda ()
                       (substitute-derivation derivation-name
                                              #:substitute-urls
                                              derivation-substitute-urls))
                     #:times 12
                     #:delay 20)
                    (read-derivation-from-file derivation-name)))))
    (match (delete-outputs derivation)
      (#t
       (let ((missing-inputs
              (find-missing-inputs (derivation-inputs derivation))))
         (if (null? missing-inputs)
             '((result . success))
             `((result         . failure)
               (failure_reason . missing_inputs)
               (missing_inputs . ,(list->vector missing-inputs))))))
      (failure
       '((result         . failure)
         (failure_reason . could_not_delete_outputs))))))

(define (perform-build derivation-name)
  (with-store store
    (set-build-options store
                       #:use-substitutes? #f)

    (parameterize ((current-build-output-port (%make-void-port "w")))
      (catch #t
        (lambda ()
          (build-things store (list derivation-name))
        #t)
      (lambda (key . args)
        (simple-format (current-error-port)
                       "error: build: ~A ~A\n"
                       key args)

        #f)))))

(define (post-build-failure uuid coordinator-uri password
                            build-id derivation)
  (simple-format #t "build ~A failed, reporting to coordinator\n"
                 build-id)
  (submit-build-result coordinator-uri uuid password
                       build-id
                       '((result . failure))))

(define (post-build-success uuid coordinator-uri password
                            build-id derivation)
  (simple-format #t "build ~A successful, reporting to coordinator\n"
                 build-id)
  (let ((output-details
         (map
          (match-lambda
            ((output-name . output)
             (simple-format #t "submitting output ~A\n"
                            (derivation-output-path output))
             (submit-output coordinator-uri uuid password
                            build-id output-name
                            (derivation-output-path output))

             (let ((path-info (with-store store
                                (query-path-info
                                 store
                                 (derivation-output-path output)))))
               `((name       . ,output-name)
                 (hash       . ,(bytevector->nix-base32-string
                                 (path-info-hash path-info)))
                 (size       . ,(path-info-nar-size path-info))
                 (references . ,(list->vector
                                 (map basename
                                      (path-info-references path-info))))))))

          (derivation-outputs (read-derivation-from-file derivation)))))

    (simple-format #t "finished submitting outputs, reporting result\n")
    (submit-build-result
     coordinator-uri uuid password build-id
     `((result  . success)
       (outputs . ,(list->vector output-details))))))
