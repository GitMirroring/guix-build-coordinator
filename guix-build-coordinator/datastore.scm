(define-module (guix-build-coordinator datastore)
  #:use-module (oop goops)
  #:duplicates (merge-generics)
  #:use-module (guix-build-coordinator datastore abstract)
  #:use-module (guix-build-coordinator datastore sqlite)
  ;; #:use-module (guix-build-coordinator datastore postgresql)
  #:re-export (datastore-store-derivation
               datastore-store-build
               datastore-new-agent
               datastore-list-agents
               datastore-find-agent
               datastore-new-agent-password
               datastore-agent-password-exists?
               datastore-find-build
               datastore-list-unprocessed-builds
               datastore-list-agent-builds
               datastore-find-derivation-outputs
               datastore-agent-for-build
               datastore-replace-build-allocation-plan
               datastore-allocate-builds-to-agent
               datastore-list-allocation-plan-builds)
  #:export (database-uri->datastore))

(define (database-uri->datastore database)
  (cond
   ((string-prefix? "pg://" database)
    (postgresql-datastore database))
   ((string-prefix? "sqlite://" database)
    (sqlite-datastore database))
   (else
    (error
     (simple-format #f "Unknown database ~A" database)))))
