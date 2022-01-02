include guile.am

bin_SCRIPTS =						\
  scripts/guix-build-coordinator			\
  scripts/guix-build-coordinator-agent			\
  scripts/guix-build-coordinator-queue-builds-from-guix-data-service

MINIMALSOURCES =						\
  guix-build-coordinator/agent-messaging.scm		\
  guix-build-coordinator/agent-messaging/abstract.scm	\
  guix-build-coordinator/agent-messaging/http.scm	\
  guix-build-coordinator/agent.scm			\
  guix-build-coordinator/config.scm			\
  guix-build-coordinator/utils.scm

ALLSOURCES =						\
  $(MINIMALSOURCES)					\
  guix-build-coordinator/agent-messaging/local.scm	\
  guix-build-coordinator/agent-messaging/http/server.scm	\
  guix-build-coordinator/build-allocator.scm		\
  guix-build-coordinator/client-communication.scm	\
  guix-build-coordinator/coordinator.scm		\
  guix-build-coordinator/datastore.scm			\
  guix-build-coordinator/datastore/abstract.scm	\
  guix-build-coordinator/datastore/postgresql.scm	\
  guix-build-coordinator/datastore/sqlite.scm		\
  guix-build-coordinator/guix-data-service.scm		\
  guix-build-coordinator/hooks.scm			\
  guix-build-coordinator/utils/fibers.scm

SOURCES = $($(CONFSOURCES))

install-data-local:
	mkdir -p "$(DESTDIR)$(pkgdatadir)" || exit 1;
	cp -r sqitch "$(DESTDIR)$(pkgdatadir)/" || exit 1;
	mkdir -p "$(DESTDIR)$(docdir)";
	cp README.org "$(DESTDIR)$(docdir)/README.org"
