(define-module (guix-build-coordinator datastore abstract)
  #:use-module (oop goops)
  #:export (<abstract-datastore>
            datastore-store-derivation
            datastore-store-build))

(define-class <abstract-datastore> ())

(define-generic datastore-store-derivation)
(define-generic datastore-store-build)
