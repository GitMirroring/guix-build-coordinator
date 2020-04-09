(define-module (guix-build-coordinator datastore abstract)
  #:use-module (oop goops)
  #:export (<abstract-datastore>
            datastore-update
            datastore-store-derivation
            datastore-store-build
            datastore-new-agent))

(define-class <abstract-datastore> ())

(define-generic datastore-store-derivation)
(define-generic datastore-store-build)
(define-generic datastore-new-agent)
(define-generic datastore-update)
