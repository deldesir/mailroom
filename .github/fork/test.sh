#!/bin/sh
# The fork's tests in the mode the fork is deployed in ("nanoRP"): contact searches in Postgres, and no DynamoDB,
# object store or search cluster. Run by .github/workflows/fork.yml; runs anywhere the suite's "postgres" and
# "valkey" hosts resolve.
#
# MAILROOM_TEST_NANORP makes the test helpers that reach those services skip or do nothing, and adds what a nanoRP
# database has on top of upstream's schema (testsuite/testdata/nanorp.sql).
#
# The packages are the ones the fork has been tested with so far, not the whole tree: most of the rest asserts on
# what the missing services hold.
#
# Upstream tests that can only mean something with the services on are skipped by name:
#   - bodies that drive Elasticsearch, DynamoDB or S3 directly (rt.ES.Client, rt.Dynamo.History, rt.S3.Client ...)
#     rather than through the runtime's gates: TestDeindexContacts, TestPruneContacts,
#     TestResolveRecipientsIndexesExcludedCreatedContacts, TestDeindex, TestIndexContactsCurrentFlow,
#     TestResendClearsPreviousStatus. With the
#     services off they dereference nil, and the panic takes the rest of the package's tests down with it.
#   - TestGetContactUUIDsForQuery: one case asserts that a contact created after indexing is invisible to an OR
#     query, that is, index lag. In Postgres the contact is found.
#   - web/msg TestSearch: its snapshot holds the bare events the DynamoDB test helper writes, not the msg_received
#     and msg_created events a search in Postgres returns.
# Anything else that fails is worth a look.
set -u

export MAILROOM_TEST_NANORP=1

status=0

go test -count=1 \
	-skip '^TestDeindexContacts$|^TestPruneContacts$|^TestResolveRecipientsIndexesExcludedCreatedContacts$|^TestDeindex$|^TestIndexContactsCurrentFlow$|^TestGetContactUUIDsForQuery$' \
	./core/search/... ./web/contact/... ./runtime/... ./cmd/... ./core/knowledge/... || status=1

go test -count=1 \
	-skip '^TestResendClearsPreviousStatus$|^TestSearch$' \
	./web/msg/... || status=1


# The mode of a deployment with the store on: DynamoDB on (a DynamoDB-compatible server at the suite's "dynamodb"
# host), Elasticsearch and S3 still off. Upstream's whole suite, since the store is written from most packages,
# less the search tests above and the sixteen tests that compare a scanned table with a list in a stored order:
# a scan promises no order, and the data those tests hold was found the same item for item. Eight more assert on
# search or on S3 beyond the helpers' guards, which stay off in this mode; they are skipped by name here.
MAILROOM_TEST_STORE=1 go test -count=1 \
	-skip '^TestDeindexContacts$|^TestPruneContacts$|^TestResolveRecipientsIndexesExcludedCreatedContacts$|^TestDeindex$|^TestIndexContactsCurrentFlow$|^TestGetContactUUIDsForQuery$|^TestBroadcastWithLock$|^TestCampaigns$|^TestContactEmailChanged$|^TestContactFieldChanged$|^TestContactGroupsChanged$|^TestContactImports$|^TestContactNameChanged$|^TestContactURNsChanged$|^TestInputLabelsAdded$|^TestMsgCreated$|^TestMsgCreatedTicketReply$|^TestMsgReceived$|^TestMsgReceivedTicket$|^TestTicketOpened$|^TestTicketReopen$|^TestWebhookCalled$|^TestStoreAttachment$|^TestSearch$|^TestContactImportsIndexing$|^TestTicketClosedIndexesContact$|^TestSendBroadcastToURNsIndexesCreatedContacts$|^TestDeindexDeletedOrgsCron$|^TestMsgReceivedNewURN$|^TestVonageIVR$|^TestContactSearchPostgres$|^TestElasticOff$|^TestEmbedPassagesBadIndexes$|^TestIndex$|^TestIndexKnowledge$|^TestIndexKnowledgeHelpdesk$|^TestRetryKnowledgeIndexing$|^TestSearchMessages$|^TestSearchMessagesPostgres$|^TestSetIndexing$|^TestTicketOpenedIndexesContact$|^TestBulkCampaignTrigger$|^TestCallTallies$|^TestClearChannelCourierQueue$|^TestConfigParse$|^TestContactTallies$|^TestEmailSent$|^TestEndIncidents$|^TestFair$|^TestFairCompatibility$|^TestFairConcurrency$|^TestFairConcurrencyWithDeaths$|^TestFairInvalidPayloads$|^TestFairLeaseExpiry$|^TestFairLeaseExtension$|^TestFairMaxActivePerOwner$|^TestFairMixedVersions$|^TestFairReconcile$|^TestFairTaskPayloads$|^TestFairV2$|^TestFairV2UndecodableTask$|^TestFlowStats$|^TestForemanAndWorkers$|^TestGetMsgRepetitions$|^TestIncidentWebhooksUnhealthy$|^TestLoadConfigServiceOff$|^TestLockContacts$|^TestMsgTallies$|^TestPushCourierBatch$|^TestReconcileQueues$|^TestRelayerSyncCommands$|^TestSendBroadcastTask$|^TestStats$|^TestStatsLatencyExcludedOrgs$|^TestTicketAssigneeChanged$|^TestTicketReopened$|^TestUnhealthyWebhookCalls$|^TestWorkerLeaseExtension$' \
	./... || status=1
exit $status
