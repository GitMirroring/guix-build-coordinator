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
  #:use-module (rnrs bytevectors)
  #:use-module (web http)
  #:use-module (guix store)
  #:use-module (guix status)
  #:use-module (guix derivations)
  #:use-module (guix-build-coordinator agent-messaging http)
  #:export (run-agent))

(define (run-agent uuid coordinator-uri password)
  (let* ((details (submit-status coordinator-uri uuid password
                                 'idle))
         (builds (let ((already-allocated-builds
                        (vector->list
                         (assoc-ref details "builds"))))
                   (if (null? already-allocated-builds)
                       (fetch-builds-for-agent
                        coordinator-uri uuid password)
                       already-allocated-builds))))
    (for-each (lambda (build)
                (let ((derivation-name (assoc-ref build "derivation-name")))
                  (pre-build-process derivation-name)
                  (let ((result (perform-build derivation-name)))
                    (post-build uuid coordinator-uri password
                                (assoc-ref build "uuid")
                                derivation-name))))
              builds)))

(define (pre-build-process derivation-name)
  (define (substitute-derivation derivation-name)
    (catch #t
      (lambda ()
        (with-store store
          (set-build-options store
                             #:print-extended-build-trace? #t
                             #:multiplexed-build-output? #t)
          (with-status-report
              (lambda (event status new)
                (print-build-event event status new)
                (match event
                  (('substituter-succeeded substituted-drv)
                   (when (string=? derivation-name
                                   substituted-drv)
                     (close-connection store)))
                  (_ #t)))
            (build-things store (list derivation-name)))))
      (lambda (key . args)
        ;; This is a hack, to ignore errors relating to closing the store
        ;; connection.
        #f)))

  (let ((derivation
         (if (file-exists? derivation-name)
             (read-derivation-from-file derivation-name)
             (and (substitute-derivation derivation-name)
                  (read-derivation-from-file derivation-name)))))

    (let* ((outputs (derivation-outputs derivation))
           (output-file-names
            (map derivation-output-path (map cdr outputs))))
      (when (any file-exists? output-file-names)
        (with-store store
          (delete-paths store output-file-names)))

      (let* ((inputs (derivation-inputs derivation))
             (output-paths
              (append-map derivation-input-output-paths inputs)))

        (with-store store
          (build-things store output-paths))))))

(define (perform-build derivation-name)
  (with-store store
    (set-build-options store
                       #:use-substitutes? #f)

    (build-things store (list derivation-name))))

(define (post-build uuid coordinator-uri password
                    build-id derivation)
  (for-each
   (match-lambda
     ((output-name . output)
      (submit-output coordinator-uri uuid password
                     build-id output-name
                     (derivation-output-path output))))
   (derivation-outputs (read-derivation-from-file derivation))))
