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
  #:use-module (ice-9 match)
  #:use-module (gcrypt random)
  #:use-module (guix derivations)
  #:use-module (guix-build-coordinator utils)
  #:use-module (guix-build-coordinator config)
  #:use-module (guix-build-coordinator datastore)
  #:export (submit-build
            new-agent
            new-agent-password
            fetch-builds
            agent-details

            build-output-file-location
            handle-build-result
            handle-setup-failure-report))

(define* (submit-build datastore derivation-file
                       #:key
                       requested-uuid
                       (priority 0))
  (unless (file-exists? derivation-file)
    (substitute-derivation derivation-file))

  (let ((derivation
         (read-derivation-from-file derivation-file))
        (uuid
         (or requested-uuid (random-v4-uuid))))

    (datastore-store-derivation datastore derivation)

    (datastore-store-build datastore
                           derivation-file
                           uuid
                           priority)

    (allocate-builds datastore)

    uuid))

(define* (new-agent datastore
                    #:key
                    requested-uuid
                    description)
  (let ((uuid (or requested-uuid
                  (random-v4-uuid))))
    (datastore-new-agent datastore
                         uuid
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

(define (allocate-builds datastore)
  (let ((agents (datastore-list-agents datastore))
        (builds (datastore-list-unprocessed-builds datastore))
        (setup-failures
         (datastore-fetch-setup-failures datastore)))

    (define (filter-builds-for-agent agent-id)
      (lambda (build)
        (let* ((build-id (assq-ref build 'uuid))
               (setup-failures-for-build
                (or (assoc-ref setup-failures build-id)
                    '())))
          (if (any (lambda (setup-failure)
                     (string=? (assq-ref setup-failure 'agent-id)
                               agent-id))
                   setup-failures-for-build)
              ;; Don't allocated builds to agents where the setup has failed
              ;; in the past
              #f
              #t))))

    (datastore-replace-build-allocation-plan
     datastore
     (append-map
      (lambda (agent-id)
        (let ((builds-for-agent
               (filter (filter-builds-for-agent agent-id)
                       builds)))
          (map (lambda (build-id ordering)
                 (list build-id
                       agent-id
                       ordering))
               (map (lambda (build)
                      (assq-ref build 'uuid))
                    builds-for-agent)
               (iota (length builds-for-agent)))))
      (map (lambda (agent)
             (assq-ref agent 'uuid))
           agents))))
  #t)

(define (fetch-builds datastore agent)
  (let ((builds (datastore-list-allocation-plan-builds
                 datastore
                 agent
                 1)))
    (unless (null? builds)
      (datastore-allocate-builds-to-agent
       datastore
       agent
       (map (lambda (build)
              (assq-ref build 'uuid))
            builds)))

    builds))

(define (agent-details datastore agent-id)
  (let ((agent (datastore-find-agent datastore agent-id))
        (allocated-builds (datastore-list-agent-builds datastore agent-id)))
    `(,@agent                           ; description
      (builds . ,(list->vector allocated-builds)))))

(define (build-output-file-location datastore build-id output-name)
  (let ((output (datastore-find-build-output datastore build-id output-name)))
    (string-append (%config 'builds-dir) "/"
                   build-id "/outputs/" output-name "/"
                   (basename output)
                   ".nar.lz")))

(define (handle-build-result datastore agent-id build-id result-json)
  (let ((result (assoc-ref result-json "result")))
    (datastore-store-build-result datastore
                                  build-id
                                  agent-id
                                  (if (string=? result "success")
                                      "success"
                                      "failure")
                                  #f))) ; TODO

(define (handle-setup-failure-report datastore agent-id build-id report-json)
  (let ((failure-reason (assoc-ref report-json "failure_reason")))
    (if (string=? failure-reason "missing_inputs")
        ;; For missing inputs, we need to store the inputs that were missing,
        ;; so that has a special function
        (datastore-store-setup-failure/missing-inputs
         datastore
         build-id
         agent-id
         (vector->list (assoc-ref report-json "missing_inputs")))
        (datastore-store-setup-failure datastore
                                       build-id
                                       agent-id
                                       failure-reason))))
