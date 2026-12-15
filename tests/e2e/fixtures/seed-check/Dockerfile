# service-1's project with seeds a release check's seed check judges, built on
# service-1's own image (docker-bake.hcl names it as the context "project").
# The e2e posts each target's image as a release of service-1, so the release
# changes only these seeds.
#
#   defects   seed_check_fits (values that fit), seed_check_long (EURO in a
#             varchar(3) column) and seed_check_hooked (a post-hook inserts a
#             row into its candidate table): the release is rejected
#             validation_failed by the last two seeds' checks.
#   own-load  seed_check_fits and the project's own postgres__load_csv_rows:
#             continuo-dbt refuses the seed build before dbt runs.
#
# Each stage restates service-1's user, which it inherits, so Dockerfile
# scanners that read only this file see that it does not run as root.
FROM project AS defects
COPY seeds/ ./seeds/
USER 1000:1000

FROM project AS own-load
COPY seeds/seed_check_fits.csv seeds/seed_check_fits.yml ./seeds/
COPY macros/ ./macros/
USER 1000:1000
