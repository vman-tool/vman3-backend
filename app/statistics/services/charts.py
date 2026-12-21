from datetime import date
from typing import Optional

from arango.database import StandardDatabase
from fastapi.concurrency import run_in_threadpool

from app.settings.services.odk_configs import fetch_odk_config
from app.settings.services.expected_deaths import get_expected_deaths_total_for_nodes
from app.shared.configs.constants import db_collections
from app.shared.configs.models import ResponseMainModel
from app.shared.configs.security import (
    build_location_limit_filter,
    build_locations_query_filter,
    parse_location_query_pairs,
)


# 5-year age bins for the Death Pyramid, top-coded at 80+ (standard
# population-pyramid convention). Index into this list is the AQL query's
# `bucketIndex` (-1 means "no usable age value" -> the separate "Unknown" bucket).
AGE_PYRAMID_BUCKETS = [f"{i}-{i + 4}" for i in range(0, 80, 5)] + ["80+"]


def _resolve_location_nodes(locations_json, field_mapping):
    """Maps the dashboard's `locations` filter - raw field/value pairs like
    [("region", "Dar_es_Salaam")] - onto (level, value) pairs matching the
    expected_deaths hierarchy's own level numbering (1=top), using this
    deployment's field_mapping to know which raw field is which level. A
    pair for an unmapped field is dropped rather than raising, matching
    parse_location_query_pairs' own "bad filter shows everything"
    tolerance.
    """
    field_to_level = {}
    for level in range(1, 5):
        field = getattr(field_mapping, f"location_level{level}", None)
        if field:
            field_to_level[field] = level
    return [
        (field_to_level[field], value)
        for field, value in parse_location_query_pairs(locations_json)
        if field in field_to_level
    ]


from app.shared.utils.cache import ttl_cache
from fastapi_cache.decorator import cache


# @cache(namespace="charts_statistics", expire=3000) # Cache for 5 minutes
async def fetch_charts_statistics( current_user: dict,paging: bool = True, page_number: int = 1, limit: int = 10, start_date: Optional[date] = None, end_date: Optional[date] = None, locations: Optional[str] = None,  date_type:Optional[str]=None, db: StandardDatabase = None) -> ResponseMainModel:
    try:
        print("Fetching charts statistics")
        config = await fetch_odk_config(db, True)
        region_field = config.field_mapping.location_level1
        district_field = config.field_mapping.location_level2
        interviewer_field = config.field_mapping.interviewer_name
        is_adult_field = config.field_mapping.is_adult
        is_child_field = config.field_mapping.is_child
        is_neonate_field = config.field_mapping.is_neonate
        consent_field = config.field_mapping.consent_id
        #
        print(date_type)
        death_date = config.field_mapping.death_date 
        submitted_date = config.field_mapping.submitted_date 
        interview_date = config.field_mapping.interview_date 
        

        if date_type is not None:
            if date_type == 'submission_date':
                today_field = submitted_date
            elif date_type == 'death_date':
                today_field = death_date
            elif date_type == 'interview_date':
                today_field = interview_date
            else:
                today_field = submitted_date
        else:
            today_field = submitted_date

        deceased_gender = config.field_mapping.deceased_gender
        age_years_field = config.field_mapping.age_years or 'ageinyears'

        print(date_type, today_field, 'today_field')

        collection = db.collection(db_collections.VA_TABLE)   # Use the actual collection name here
        bind_vars = {}
        filters = []
        ## filter by location limits
        location_limit_filter = build_location_limit_filter(current_user, bind_vars)
        if location_limit_filter:
            filters.append(location_limit_filter)
        ##
        if start_date:
            filters.append(f"doc.{today_field} >= @start_date")
            bind_vars["start_date"] = str(start_date)

        if end_date:
            filters.append(f"doc.{today_field} <= @end_date")
            bind_vars["end_date"] = str(end_date)
            
            print(bind_vars)

        locations_filter = build_locations_query_filter(locations, bind_vars)
        if locations_filter:
            filters.append(locations_filter)

        filter_query = "FILTER " + " AND ".join(filters) + " " if filters else ""

        # location_level2 (district) isn't always mapped - some deployments
        # only configure admin level 1. Interpolating a blank field name as
        # `doc.` is invalid AQL and fails this whole combined query, taking
        # every chart on the dashboard down with it (not just the geo stats),
        # so district is only added to the query when it's actually mapped.
        geo_district_field = f", district: doc.{district_field}" if district_field else ""
        distinct_districts_expr = "LENGTH(geoData)" if district_field else "0"

        # consent_id isn't always mapped (same blank-field-name hazard as
        # district above) - skip the aggregation rather than interpolate
        # `doc.` into the AQL, which would fail the whole combined query.
        consented_count_expr = (
            f"SUM(FOR doc IN {collection.name} {filter_query} "
            f"FILTER LOWER(TRIM(TO_STRING(doc.{consent_field}))) == 'yes' RETURN 1)"
        ) if consent_field else "0"

        # interviewer_name isn't guaranteed non-blank either (same blank-
        # field-name hazard as district/consent above) - the top-interviewers
        # breakdown below is skipped, not interpolated blank, when it isn't
        # mapped for this deployment.
        top_interviewers_expr = (
            f"""(
                FOR d IN grouped[*].doc
                FILTER d.{interviewer_field} != null AND d.{interviewer_field} != ''
                COLLECT interviewer = d.{interviewer_field} WITH COUNT INTO c
                SORT c DESC
                LIMIT 3
                RETURN {{ name: interviewer, count: c }}
            )"""
        ) if interviewer_field else "[]"

        combined_query = f"""
            LET monthlySubmissions = (
                FOR doc IN {collection.name}
                {filter_query}
                LET parsedDate = DATE_TIMESTAMP(doc.{today_field})
                FILTER parsedDate != null
                COLLECT month = DATE_MONTH(parsedDate), year = DATE_YEAR(parsedDate) INTO grouped
                LET count = LENGTH(grouped)
                LET dateMin = MIN(grouped[*].parsedDate)
                LET dateMax = MAX(grouped[*].parsedDate)
                LET topInterviewers = {top_interviewers_expr}
                LET topRegions = (
                    FOR d IN grouped[*].doc
                    FILTER d.{region_field} != null AND d.{region_field} != ''
                    COLLECT region = d.{region_field} WITH COUNT INTO c
                    SORT c DESC
                    LIMIT 3
                    RETURN {{ name: region, count: c }}
                )
                SORT year, month
                RETURN {{
                    month, year, count,
                    date_min: dateMin != null ? DATE_ISO8601(dateMin) : null,
                    date_max: dateMax != null ? DATE_ISO8601(dateMax) : null,
                    top_interviewers: topInterviewers,
                    top_regions: topRegions
                }}
            )

            LET distributionByAge = (
                LET ageGroups = [
                    {{ ageGroup: "adult", count: 0 }},
                    {{ ageGroup: "child", count: 0 }},
                    {{ ageGroup: "neonatal", count: 0 }}
                ]

                LET results = (
                   
                    FOR doc IN {collection.name}
                    {filter_query}
    LET ageGroup = FIRST(
        FOR key IN ["adult", "child", "neonatal"]
            FILTER (key == "adult" AND TO_STRING(doc.{is_adult_field}) == '1') OR
                   (key == "child" AND TO_STRING(doc.{is_child_field}) == '1') OR
                   (key == "neonatal" AND TO_STRING(doc.{is_neonate_field}) == '1')
            RETURN key
    ) || "unknown"

    COLLECT group = ageGroup WITH COUNT INTO count
    RETURN {{ group, count }}
                )

                RETURN MERGE(
                    FOR ageGroup IN ageGroups
                        LET matched = FIRST(FOR result IN results FILTER result.group == ageGroup.ageGroup RETURN result)
                        RETURN {{ [ageGroup.ageGroup]: matched != null ? matched.count : ageGroup.count }}
                )
            )

            LET genderDistribution = (
                LET genderGroups = [
                    {{ gender: "male", count: 0 }},
                    {{ gender: "female", count: 0 }},
                    {{ gender: "other", count: 0 }}
                ]

                LET genderResults = (
                    FOR doc IN {collection.name}
                    {filter_query}
                    LET gender = FIRST(
                        FOR key IN ["male", "female", "other"]
                            FILTER (key == "male" AND doc.{deceased_gender} == "male") OR 
                                (key == "female" AND doc.{deceased_gender} == "female") OR 
                                (key == "other" AND doc.{deceased_gender} == "other")
                            RETURN key
                    ) || "unknown"

                    COLLECT group = gender WITH COUNT INTO count
                    RETURN {{ group, count }}
                )

                RETURN MERGE(
                    FOR genderGroup IN genderGroups
                        LET matched = FIRST(FOR result IN genderResults FILTER result.group == genderGroup.gender RETURN result)
                        RETURN {{ [genderGroup.gender]: matched != null ? matched.count : genderGroup.count }}
                )
            )

            LET deathPyramidRaw = (
                FOR doc IN {collection.name}
                {filter_query}
                LET ageVal = doc.{age_years_field}
                LET hasAge = ageVal != null AND TO_STRING(ageVal) != ''
                LET ageNum = hasAge ? TO_NUMBER(ageVal) : null
                LET bucketIndex = hasAge ? (ageNum >= 80 ? 16 : FLOOR(ageNum / 5)) : -1
                LET sex = FIRST(
                    FOR key IN ["male", "female"]
                        FILTER (key == "male" AND doc.{deceased_gender} == "male") OR
                               (key == "female" AND doc.{deceased_gender} == "female")
                        RETURN key
                )
                FILTER sex != null
                COLLECT bucket = bucketIndex, sexGroup = sex WITH COUNT INTO count
                RETURN {{ bucketIndex: bucket, sex: sexGroup, count }}
            )

            LET deathPyramidOtherSexExcluded = FIRST(
                FOR doc IN {collection.name}
                {filter_query}
                FILTER doc.{deceased_gender} != "male" AND doc.{deceased_gender} != "female"
                COLLECT WITH COUNT INTO c
                RETURN c
            )

            LET dataOverview = FIRST(
                FOR doc IN {collection.name}
                {filter_query}
                COLLECT AGGREGATE
                    total_count = COUNT(),
                    first_date  = MIN(doc.{today_field}),
                    last_date   = MAX(doc.{today_field})
                RETURN {{
                    total: total_count,
                    first_submission: first_date,
                    last_submission: last_date
                }}
            )

            LET geoData = (
                FOR doc IN {collection.name}
                {filter_query}
                RETURN DISTINCT {{ region: doc.{region_field}{geo_district_field} }}
            )
            LET distinctRegions   = LENGTH(UNIQUE(geoData[*].region))
            LET distinctDistricts = {distinct_districts_expr}
            LET consentedCount    = {consented_count_expr}

            RETURN {{
                monthly_submissions: monthlySubmissions,
                distribution_by_age: distributionByAge,
                gender_distribution: genderDistribution,
                death_pyramid_raw: deathPyramidRaw,
                death_pyramid_other_sex_excluded: deathPyramidOtherSexExcluded,
                data_overview: {{
                    total: dataOverview.total,
                    first_submission: dataOverview.first_submission,
                    last_submission: dataOverview.last_submission,
                    distinct_regions: distinctRegions,
                    distinct_districts: distinctDistricts,
                    consented: consentedCount
                }}
            }}
        """
        

        # print(combined_query)
        # Execute the combined query
        def execute_query():
            cursor = db.aql.execute(combined_query, bind_vars=bind_vars)
            return cursor.next()

        result = await run_in_threadpool(execute_query)

        # A flat monthly target line for the Monthly Submissions chart: the
        # annual expected deaths for whichever period is most relevant,
        # divided by 12 - scoped to the dashboard's location filter when one
        # is applied (e.g. filtering to "Dar es Salaam" targets just that
        # region's own expected deaths, not the whole country), and to the
        # country-wide total (every top-level admin unit) otherwise. There's
        # no year filter on this chart yet (that's the planned global date
        # filter), so the most recent year with data is used as a stand-in
        # for "the current target" - falls back to a single-period ("total")
        # file, or None when no expected_deaths data has been imported at
        # all (or none matches the current location filter).
        location_nodes = _resolve_location_nodes(locations, config.field_mapping)
        totals_by_period = await get_expected_deaths_total_for_nodes(db, location_nodes)
        numeric_years = [p for p in totals_by_period if p.isdigit()]
        monthly_target = None
        if numeric_years:
            monthly_target = totals_by_period[max(numeric_years)] / 12
        elif "total" in totals_by_period:
            monthly_target = totals_by_period["total"] / 12

        monthly_submissions_data = result['monthly_submissions']
        distribution_by_age_data = result['distribution_by_age'][0]
        distribution_by_gender = result['gender_distribution'][0]
        data_overview = result.get('data_overview', {})

        # Zero-filled 17 five-year bins + "Unknown" (bucketIndex -1), built in
        # Python rather than nested inside the AQL MERGE template the other
        # branches use - 17x2 combinations make that template unreadable for
        # not much benefit.
        pyramid_counts = {
            (row["bucketIndex"], row["sex"]): row["count"]
            for row in (result.get("death_pyramid_raw") or [])
        }
        death_pyramid_buckets = [
            {
                "bucket": label,
                "male": pyramid_counts.get((i, "male"), 0),
                "female": pyramid_counts.get((i, "female"), 0),
            }
            for i, label in enumerate(AGE_PYRAMID_BUCKETS)
        ]
        death_pyramid_buckets.append({
            "bucket": "Unknown",
            "male": pyramid_counts.get((-1, "male"), 0),
            "female": pyramid_counts.get((-1, "female"), 0),
        })

        # Structure the combined response
        response_data = {
            "monthly_submissions": monthly_submissions_data,
            "monthly_target": monthly_target,
            "distribution_by_age": {
                "neonates": distribution_by_age_data["neonatal"],
                "children": distribution_by_age_data["child"],
                "adults": distribution_by_age_data["adult"],
            },
            "distribution_by_gender": distribution_by_gender,
            "death_pyramid": {
                "buckets": death_pyramid_buckets,
                "other_sex_excluded": result.get("death_pyramid_other_sex_excluded") or 0,
            },
            "data_overview": data_overview,
        }

        return ResponseMainModel(
            data=response_data,
            message="Statistics fetched successfully",
            total=None
        )

    except Exception as e:
        print(e)
        return ResponseMainModel(
            data=None,
            message="Failed to fetch statistics",
            error=str(e),
            total=None
        )