# An image whose user is a name, not a number. Kubernetes cannot check that a
# user named by name is not root, so under runAsNonRoot the kubelet refuses to
# start its container. The e2e test
# TestE2E_StartFailure_AnImageWhoseUserIsANameFailsToStart runs it as a python
# node's image and expects every attempt to fail image_user. scripts/setup.sh
# and tests/e2e/provision-k8s-test-env.sh build it as
# continuo-e2e-named-user:latest and push it to the local registry kind pulls
# from, under a tag of its content (scripts/lib/registry.sh). It builds
# on continuo-dbt, the smallest image the e2e stack already holds (a static
# program on scratch); its container never starts, so nothing in it runs.
FROM continuo-dbt:latest
USER continuo
