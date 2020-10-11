;;; guix-build-coordinator
;;;
;;; Copyright © 2020 Christopher Baines <mail@cbaines.net>
;;;
;;; This file is part of the guix-build-coordinator.
;;;
;;; guix-data-service is free software; you can redistribute it and/or modify it
;;; under the terms of the GNU General Public License as published by
;;; the Free Software Foundation; either version 3 of the License, or
;;; (at your option) any later version.
;;;
;;; guix-data-service is distributed in the hope that it will be useful, but
;;; WITHOUT ANY WARRANTY; without even the implied warranty of
;;; MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
;;; General Public License for more details.
;;;
;;; You should have received a copy of the GNU General Public License
;;; along with the guix-data-service.  If not, see
;;; <http://www.gnu.org/licenses/>.

;;; Run the following command to enter a development environment for
;;; the guix-build-coordinator:
;;;
;;;  $ guix environment -l guix-dev.scm

(use-modules ((guix licenses) #:prefix license:)
             (guix packages)
             (guix download)
             (guix git-download)
             (guix utils)
             (guix build-system gnu)
             (gnu packages)
             (gnu packages autotools)
             (gnu packages databases)
             (gnu packages gnupg)
             (gnu packages guile)
             (gnu packages guile-xyz)
             (gnu packages package-management)
             (gnu packages perl)
             (gnu packages pkg-config)
             (gnu packages ruby)
             (gnu packages sqlite)
             (gnu packages texinfo)
             (srfi srfi-1))

(define guile3.0-readline
  (if (defined? 'guile3.0-readline
        (resolve-interface '(gnu packages guile)))
      guile3.0-readline
      guile-readline))

(define my-guile
  (if (defined? 'guile-3.0-latest
        (resolve-interface '(gnu packages guile)))
      guile-3.0-latest
      guile-next))

(define-public guile-prometheus
  (package
    (name "guile-prometheus")
    (version "0")
    (source (origin
              (method git-fetch)
              (uri (git-reference
                    (commit "5acbc44d2d6c89fd984ef2353f81f73d4e227a33")
                    (url "https://git.cbaines.net/git/guile/prometheus")))
              (sha256
               (base32
                "07qzj9nmlih6widndwk47x4nwwy5xdh32i51lym6j0ycbvb3fn0r"))
              (file-name (string-append name "-" version "-checkout"))))
    (build-system gnu-build-system)
    (native-inputs
     `(("pkg-config" ,pkg-config)
       ("autoconf" ,autoconf)
       ("automake" ,automake)))
    (inputs
     `(("guile" ,my-guile)))
    (home-page "https://git.cbaines.net/guile/prometheus/")
    (synopsis "")
    (description
     "")
    (license license:gpl3+)))

(package
  (name "guix-build-coordinator")
  (version "0.0.0")
  (source #f)
  (build-system gnu-build-system)
  (inputs
   `(("guix" ,guix)
     ("guile-json" ,guile3.0-json)
     ("guile-squee" ,guile3.0-squee)
     ("guile-fibers" ,guile3.0-fibers)
     ("guile-gcrypt" ,guile3.0-gcrypt)
     ("guile-readline" ,guile-readline)
     ("guile-zlib" ,guile-zlib)
     ("guile-lzlib" ,guile-lzlib)
     ("guile-prometheus" ,guile-prometheus)
     ("guile" ,my-guile)
     ("postgresql" ,postgresql)
     ("sqlite" ,sqlite)
     ("perl" ,perl)
     ("sqitch" ,sqitch)
     ("perl-dbd-sqlite" ,perl-dbd-sqlite)))
  (native-inputs
   `(("autoconf" ,autoconf)
     ("automake" ,automake)
     ("ephemeralpg" ,ephemeralpg)
     ("pkg-config" ,pkg-config)
     ("ruby-rerun" ,ruby-rerun)))
  (synopsis "TODO")
  (description "TODO")
  (home-page "TODO")
  (license license:gpl3+))
