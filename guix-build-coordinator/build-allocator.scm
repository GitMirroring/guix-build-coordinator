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

(define-module (guix-build-coordinator build-allocator)
  #:use-module (srfi srfi-1)
  #:use-module (guix-build-coordinator datastore)
  #:use-module (guix-build-coordinator coordinator)
  #:export (basic-build-allocation-strategy))

(define (basic-build-allocation-strategy datastore)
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
