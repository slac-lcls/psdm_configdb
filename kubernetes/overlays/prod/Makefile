CONFIGDB_SECRET_PATH ?= secret/lcls/psdm/prod/configdb/mongo
ROLEDB_SECRET_PATH ?= secret/lcls/psdm/prod/roledb/mongo
PSWEB_KRBSECRET_PATH ?= secret/lcls/psdm/psdm-datamgr/psweb/krbkeytab
PSWEB_HTPSECRET_PATH ?= secret/lcls/psdm/psdm-datamgr/psweb/htpasswd
K8S_CONTEXT ?= psdm-datamgr

.PHONY: ensure-context
ensure-context:
	@kubectl config use-context ${K8S_CONTEXT}

secrets:
	mkdir -p etc/.secrets/
	vault kv get -field=configdb_url $(CONFIGDB_SECRET_PATH)  > etc/.secrets/configdb_url
	vault kv get -field=ROLEDB_URL $(ROLEDB_SECRET_PATH) > etc/.secrets/roledb_url
	vault kv get -field=krbkeytab $(PSWEB_KRBSECRET_PATH) | base64 --decode --ignore-garbage > etc/.secrets/keytab
	vault kv get -field=htpasswd $(PSWEB_HTPSECRET_PATH) | base64 --decode --ignore-garbage > etc/.secrets/htpasswd

clean-secrets:
	shred etc/.secrets/configdb_url
	shred etc/.secrets/roledb_url
	shred etc/.secrets/keytab
	shred etc/.secrets/htpasswd
	rm -rf etc/

run-apply:
	kubectl apply -k .

apply: ensure-context secrets run-apply clean-secrets

run-delete:
	kubectl delete -k .

delete: ensure-context secrets run-delete clean-secrets

run-dump:
	kubectl kustomize .

dump: secrets run-dump clean-secrets
