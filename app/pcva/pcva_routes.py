from io import BytesIO
import json
from typing import Dict, List, Optional

from arango.database import StandardDatabase
from fastapi import APIRouter, Body, Depends, File, HTTPException, Query, UploadFile, status
import pandas as pd
import numpy as np

from app.pcva.requests.icd10_request_classes import (
    ICD10CategoryRequestClass,
    ICD10CategoryTypeRequestClass,
    ICD10CategoryTypeUpdateClass,
    ICD10CategoryUpdateClass,
    ICD10CreateRequestClass,
    ICD10UpdateRequestClass,
)
from app.pcva.requests.va_request_classes import (
    AssignVARequestClass,
    PCVAResultsRequestClass,
)
from app.pcva.services.icd10_services import (
    create_icd10_categories_service,
    create_icd10_category_types_service,
    create_or_icd10_categories_from_file,
    get_icd10_categories_service,
    create_icd10_codes,
    create_or_icd10_codes_from_file,
    get_icd10_category_types_service,
    get_icd10_codes,
    update_icd10_categories_service,
    update_icd10_category_types_service,
    update_icd10_codes,
)
from app.pcva.services.va_records_services import get_concordant_va_service
from app.pcva.services.va_records_services import (
    assign_va_service,
    code_assigned_va_service,
    export_pcva_results,
    get_coded_va_details,
    get_coded_va_service,
    get_coders,
    get_configurations_service,
    get_discordant_messages_service,
    get_discordants_va_service,
    get_form_questions_service,
    get_pcva_results,
    get_unassigned_va_service,
    get_va_assignment_service,
    get_uncoded_assignment_service,
    read_discordants_message,
    save_configurations_service,
    unassign_va_service,
)
from app.shared.configs.arangodb import get_arangodb_session
from app.shared.configs.models import ResponseMainModel
from app.shared.configs.constants import AccessPrivileges
from app.users.decorators.user import check_privileges, get_current_user, oauth2_scheme
from app.users.models.user import User
from app.shared.services.va_records import shared_fetch_va_records
from app.pcva.requests.configurations_request_classes import PCVAConfigurationsRequest
from app.utilits.db_logger import log_to_db

pcva_router = APIRouter(
    prefix="/pcva",
    tags=["PCVA"],
    responses={404: {"description": "Not found"}},
    dependencies=[Depends(oauth2_scheme), Depends(get_current_user)]
)

pcva_socket_router = APIRouter(
    prefix="/pcva",
    tags=["PCVA"],
    responses={404: {"description": "Not found"}},
)

#@log_to_db(context="get_va_records", log_args=True)     
@pcva_router.get("", status_code=status.HTTP_200_OK)
async def get_va_records(
    paging: Optional[bool] = Query(None, alias="paging"),
    page_number: Optional[int] = Query(1, alias="page_number"),
    limit: Optional[int] = Query(None, alias="limit"),
    include_assignment: Optional[str] = Query(None, alias="include_assignment"),
    format_records: Optional[bool] = Query(True, alias="format_records"),
    va_id: Optional[str] = Query(None, alias="va_id"),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:

    try:
        allowPaging = paging if paging is not None else True
        include_assignment = False if include_assignment is not None and include_assignment.lower() == 'false' else True
        filters = {}
        if va_id is not None:
            filters = {
                "instanceid": va_id
            }
        return await shared_fetch_va_records(paging = allowPaging, page_number = page_number, limit = limit, include_assignment = include_assignment, filters=filters, format_records=format_records, db=db)
        
    except Exception as e:
        raise e
#@log_to_db(context="get_unassigned_va_records", log_args=True)     
@pcva_router.get("/get-unassigned-va", status_code=status.HTTP_200_OK)
async def get_unassigned_va_records(
    paging: Optional[bool] = Query(None, alias="paging"),
    page_number: Optional[int] = Query(1, alias="page_number"),
    limit: Optional[int] = Query(10, alias="limit"),
    coder: Optional[str] = Query(None, alias="coder"),
    location: Optional[str] = Query(None, alias="location", description="Value of the configured level-1 location field"),
    start_date: Optional[str] = Query(None, alias="start_date", description="ISO date, inclusive"),
    end_date: Optional[str] = Query(None, alias="end_date", description="ISO date, inclusive"),
    data_source: Optional[str] = Query(None, alias="data_source", description="odk_api or uploaded_csv"),
    assigned_to: Optional[str] = Query(None, alias="assigned_to", description="uuid of a coder whose assigned records to show"),
    search_va_id: Optional[str] = Query(None, alias="search_va_id", description="Case-insensitive substring match against the VA ID"),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:

    try:
        allowPaging = paging if paging is not None else True

        return await get_unassigned_va_service(
            paging=allowPaging, page_number=page_number, limit=limit, coder=coder,
            location=location, start_date=start_date, end_date=end_date,
            data_source=data_source, assigned_to=assigned_to, search_va_id=search_va_id, db=db)
        
    except Exception as e:
        raise e


#@log_to_db(context="get_va_for_unnassignment", log_args=True)    
@pcva_router.get("/get-uncoded-assigned-va", status_code=status.HTTP_200_OK)
async def get_va_for_unnassignment(
    paging: bool = Query(None, alias="paging"),
    page_number: int = Query(1, alias="page_number"),
    limit: int = Query(10, alias="limit"),
    coder: Optional[str] = Query(None, alias="coder"),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:

    try:
        allowPaging = paging if paging is not None else True
        
        return await get_uncoded_assignment_service(paging = allowPaging, page_number = page_number, limit = limit, coder = coder, db=db)
        
    except Exception as e:
        raise e

@log_to_db(context="get_icd10_category_types", log_args=True)    
@pcva_router.get(
        path="/icd10-category-types", 
        status_code=status.HTTP_200_OK,
)
async def get_icd10_category_types(
    paging: Optional[bool] = Query(None, alias="paging"),
    page_number: Optional[int] = Query(1, alias="page_number"),
    limit: Optional[int] = Query(10, alias="limit"),
    include_deleted: Optional[str] = Query(None, alias="include_deleted"),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:

    try:
        allowPaging = paging if paging is not None else True
        include_deleted = False if include_deleted is not None and include_deleted.lower() == 'false' else True
        return await get_icd10_category_types_service(
            paging = allowPaging, 
            page_number = page_number, 
            limit = limit, 
            include_deleted = include_deleted, 
            db = db)
    except:
        raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed get icd10 category types")

@log_to_db(context="create_icd10_category_types", log_args=True)  
@pcva_router.post("/create-icd10-category-types", status_code=status.HTTP_201_CREATED)
async def create_icd10_category_types(
    category_types: List[ICD10CategoryTypeRequestClass],
    user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:

    try:
        return await create_icd10_category_types_service(category_types, user, db)
    except:
        raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed create icd10 category types")

@log_to_db(context="update_icd10_category_types", log_args=True)  
@pcva_router.post(
        path="/update-icd10-category-types", 
        status_code=status.HTTP_200_OK,
        description="Submit array of icd10 category types in a json format"
)
async def update_icd10_category_types(
    category_types: List[ICD10CategoryTypeUpdateClass],
    user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:
    try:
        return await update_icd10_category_types_service(category_types, user, db)
    except:
        raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed update icd10 category types")



@log_to_db(context="get_icd10_categories", log_args=True)    
@pcva_router.get(
        path="/icd10-categories", 
        status_code=status.HTTP_200_OK,
)
async def get_icd10_category(
    paging: Optional[bool] = Query(None, alias="paging"),
    page_number: Optional[int] = Query(1, alias="page_number"),
    limit: Optional[int] = Query(10, alias="limit"),
    include_deleted: Optional[str] = Query(None, alias="include_deleted"),
    search_term: Optional[str] = Query(None, alias="search_term"),
    types: Optional[str] = Query(None, alias="types"),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:

    try:
        allowPaging = paging if paging is not None else True
        include_deleted = False if include_deleted is not None and include_deleted.lower() == 'false' else True
        filters: Dict = {}
        if search_term and search_term != "":
            filters["like_conditions"] =  [{'name': search_term}]
        if types and types.strip():
            filters['in_conditions'] = [{"type": [type.strip() for type in types.split(",")]}]

        return await get_icd10_categories_service(
            paging = allowPaging, 
            page_number = page_number, 
            limit = limit,
            filters = filters, 
            include_deleted = include_deleted,
            db = db)
    except Exception as e:
        print("Error: ", e)
        raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed get icd10 categories")

#@log_to_db(context="create_icd10_categories", log_args=True)  
@pcva_router.post("/create-icd10-categories", status_code=status.HTTP_201_CREATED)
async def create_icd10_categories(
    categories: List[ICD10CategoryRequestClass],
    user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:

    try:
        return await create_icd10_categories_service(categories, user, db)
    except Exception as e:
        raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed create icd10 categories")

#@log_to_db(context="update_icd10_categories", log_args=True)  
@pcva_router.post(
        path="/update-icd10-categories", 
        status_code=status.HTTP_200_OK,
        description="Submit array of icd10 categories in a json format"
)
async def update_icd10_category(
    categories: List[ICD10CategoryUpdateClass],
    user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:
    try:
        return await update_icd10_categories_service(categories, user, db)
    except:
        raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed update icd10 codes")


@log_to_db(context="upload_categories_file", log_args=True)  
@pcva_router.post(
        path="/upload-icd10-categories-data", 
        status_code=status.HTTP_200_OK,
        description="Update categories in excel or csv or json format"
)
async def upload_categories_file(
    file: UploadFile = File(),
    user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)
    ) -> ResponseMainModel:
    try:
        file_extension = file.filename.split(".")[-1].lower()

        content = await file.read()
        file_content = BytesIO(content)

        if file_extension == "csv":
            df = pd.read_csv(file_content)
        elif file_extension == "xlsx" or file_extension == "xls":
            df = pd.read_excel(file_content)
        elif file_extension == "json":
            data = json.loads(content)
            df = pd.json_normalize(data)
        else:
            raise HTTPException(status_code=400, detail="Invalid file type")
        df = df.replace({np.nan: None})
        data_dictionary = df.to_dict(orient="records")
        return await create_or_icd10_categories_from_file(data_dictionary, user, db)
    except Exception as e:
        raise e


@log_to_db(context="upload_file", log_args=True)  
@pcva_router.post(
        path="/upload-icd10-data", 
        status_code=status.HTTP_200_OK,
        description="Update categories in excel or csv or json format"
)
async def upload_file(
    file: UploadFile = File(),
    user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)
    ) -> ResponseMainModel:
    try:
        file_extension = file.filename.split(".")[-1].lower()

        content = await file.read()
        file_content = BytesIO(content)

        if file_extension == "csv":
            df = pd.read_csv(file_content)
        elif file_extension == "xlsx" or file_extension == "xls":
            df = pd.read_excel(file_content)
        elif file_extension == "json":
            data = json.loads(content)
            df = pd.json_normalize(data)
        else:
            raise HTTPException(status_code=400, detail="Invalid file type")
        df = df.replace({np.nan: None})
        data_dictionary = df.to_dict(orient="records")
        return await create_or_icd10_codes_from_file(data_dictionary, user, db)
    except Exception as e:
        raise e




#@log_to_db(context="get_icd10", log_args=True)  
@pcva_router.get(
        path="/get-icd10", 
        status_code=status.HTTP_200_OK,
        description="Get ICD10 as saved in our database"
)
async def get_icd10(
    paging: bool = Query(None, alias="paging"),
    page_number: int = Query(1, alias="page_number"),
    limit: int = Query(None, alias="limit"),
    include_deleted: Optional[str] = Query(None, alias="include_deleted"),
    search_term: Optional[str] = Query(None, alias="search_term"),
    categories: Optional[str] = Query(None, alias="categories"),
    types: Optional[str] = Query(None, alias="types"),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:

    try:
        allowPaging = paging if paging is not None else True

        include_deleted = False if include_deleted is not None and include_deleted.lower() == 'false' else True
        filters = {}
        if search_term and search_term.strip():
            filters["like_conditions"] =  [{'name': search_term}, {'code': search_term}]
        if categories and categories.strip():
            filters['in_conditions'] = [{"category" : categories.split(',')}]

        return await get_icd10_codes(
            paging = allowPaging, 
            page_number = page_number, 
            limit = limit, 
            include_deleted = include_deleted,
            filters = filters,
            type=types,
            db = db)
    except Exception as e:
        raise e


#@log_to_db(context="create_icd10", log_args=True)  
@pcva_router.post(
        path="/create-icd10", 
        status_code=status.HTTP_201_CREATED,
        response_description="Submit array of icd10 codes in a json format"
)
async def create_icd10(
    codes: List[ICD10CreateRequestClass],
    user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:

    try:
        return await create_icd10_codes(codes, user, db)
    except:
        raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed create icd10 codes")

#@log_to_db(context="update_icd10", log_args=True)  
@pcva_router.post(
        path="/update-icd10", 
        status_code=status.HTTP_200_OK,
        response_description="Submit array of icd10 codes in a json format"
)
async def update_icd10(
    codes: List[ICD10UpdateRequestClass],
    user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:
    try:
        return await update_icd10_codes(codes, user, db)
    except:
        raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed update icd10 codes")


#@log_to_db(context="get_assigned_va", log_args=True) 
@pcva_router.get("/coders", status_code=status.HTTP_200_OK)
async def get_coders_route(
    paging: Optional[bool] = Query(False, alias="paging"),
    page_number: Optional[int] = Query(1, alias="page_number"),
    limit: Optional[int] = Query(10, alias="limit"),
    include_deleted: Optional[bool] = Query(False, alias="include_deleted"),
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:
    try:
        return await get_coders(
            paging = paging,
            page_number = page_number,
            limit = limit,
            include_deleted = include_deleted,
            current_user = current_user,
            db = db
        )
    except Exception as e:
         raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Failed to get coders: {e}")



#@log_to_db(context="va-assignments", log_args=True) 
@pcva_router.get("/va-assignments", status_code=status.HTTP_200_OK)
async def get_va_assignments(
    paging: Optional[bool] = Query(None, alias="paging"),
    page_number: Optional[int] = Query(1, alias="page_number"),
    limit: Optional[int] = Query(10, alias="limit"),
    include_deleted: Optional[str] = Query(None, alias="include_deleted"),
    va_id: Optional[str] = Query(None, alias="va_id"),
    coder: Optional[str] = Query(None, alias="coder"),
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:

    try:
        filters = {}
        if coder: 
            filters['coder'] = coder
        allowPaging = paging if paging is not None else True
        include_deleted = True if include_deleted is not None and include_deleted.lower() == 'true' else False
        
        return await get_va_assignment_service(allowPaging, page_number, limit, include_deleted, filters, current_user, db)    
    except Exception as e:
        raise e

#@log_to_db(context="assign_va", log_args=True) 
@pcva_router.post(
        "/assign-va", 
        status_code=status.HTTP_201_CREATED, 
        description="vaIds should be array of vaId, new_coder (user uuid) must be there and if you're not updating, then leave it empty. coder must have a user uuid")
async def assign_va(
    vaAssignment: AssignVARequestClass,
    user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)):

    try:
        return await assign_va_service(vaAssignment, User(**user), db)    
    except Exception as e:
        raise e



#@log_to_db(context="unassign_va", log_args=True) 
@pcva_router.post(
        "/unassign-va", 
        status_code=status.HTTP_201_CREATED, 
        description="vaIds should be array of vaId. coder must have a user uuid")
async def unassign_va(
    vaAssignment: AssignVARequestClass,
    user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)):

    try:
        return await unassign_va_service(vaAssignment, User(**user), db)    
    except Exception as e:
        raise e

#@log_to_db(context="get_coded_va", log_args=True) 
@pcva_router.get("/get-coded-va", status_code=status.HTTP_200_OK)
async def get_coded_va(
    coder: Optional[str] = Query(None, alias="coder"),
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:

    try:
        return  await get_coded_va_service(
            paging=True, 
            page_number=1,
            limit=10,
            coder = coder,
            current_user = User(**current_user), 
            db = db)
    except Exception as e:
        raise e



@pcva_router.get("/get-coded-va-details/{va_id}", status_code=status.HTTP_200_OK)
async def get_coded_va(
    va_id: str,
    coder: Optional[str] = Query(None, alias="coder"),
    include_history: Optional[bool] = Query(False, alias="include_history"),
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:

    try:
        return  await get_coded_va_details(
            paging=True, 
            page_number=1,
            limit=10,
            va=va_id,
            coder = coder,
            include_history = include_history,
            current_user = User(**current_user), 
            db = db)
    except Exception as e:
        raise e

@pcva_router.post("/code-assigned-va", status_code=status.HTTP_200_OK)
async def code_assigned_va(
    coded_va: PCVAResultsRequestClass,
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)) -> ResponseMainModel:
    try:
        return  await code_assigned_va_service(coded_va, current_user = User(**current_user), db = db)
    except Exception as e:
        raise e

@pcva_router.get("/get-discordants", status_code=status.HTTP_200_OK)
async def get_discordants(
    paging: bool = Query(None, alias='paging'),
    page_number: int = Query(1, alias='page_number'),
    limit: int = Query(10, alias='limit'),
    coder: str = Query(None, alias="coder"),
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)):
    try:
        return  await get_discordants_va_service(paging = paging, page_number = page_number, limit = limit, coder = coder, db = db)
    except Exception as e:
        raise e
    

@pcva_router.get("/get-discordant-messages/{va_id}", status_code=status.HTTP_200_OK)
async def get_discordant_messages(
    va_id: str,
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)):
    try:
        return  await get_discordant_messages_service(va_id=va_id, coder=current_user.get("uuid", ""), db = db)
    except Exception as e:
        raise e
    
@pcva_router.post("/messages/{va_id}/read")
async def mark_message_as_read(
    va_id: str,
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)
    ):
    try:
        return await read_discordants_message(va_id=va_id, user_uuid=current_user.get("uuid", ""), db=db)
    except Exception as e:
        raise e                           

@pcva_router.get("/get-pcva-results", status_code=status.HTTP_200_OK)
async def get_coded_vas(
    paging: bool = Query(None, alias='paging'),
    page_number: int = Query(1, alias='page_number'),
    limit: int = Query(10, alias='limit'),
    coder: str = Query(None, alias="coder"),
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)):
    try:
        return  await get_pcva_results(paging = paging, page_number = page_number, limit = limit, db = db)
    except Exception as e:
        raise e

@pcva_router.get("/export-pcva-results", status_code=status.HTTP_200_OK)
async def export_coded_vas(
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)):
    try:
        return  await export_pcva_results(db = db)
    except Exception as e:
        raise e
    

@pcva_router.get("/form-questions", status_code=status.HTTP_200_OK)
async def get_form_questions(
    questions_keys: Optional[str] = Query(None, alias="question_id", description="If you need many, separate questons keys by comma, Do not specify to get all the questions"),
    current_user: User = Depends(get_arangodb_session),
    db: StandardDatabase = Depends(get_arangodb_session)
) -> ResponseMainModel:
    try:
        fields_to_be_queried = {"name": questions_keys.split(',')} if questions_keys else []
        
        filters = {
            "in_conditions": fields_to_be_queried
        } if questions_keys else {}

        return await get_form_questions_service(filters=filters, db=db)

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    

@pcva_router.post("/save-configurations", status_code=status.HTTP_200_OK)
async def save_configurations(
    configs: PCVAConfigurationsRequest,
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)
) -> ResponseMainModel:
    try:
        return await save_configurations_service(configs=configs, current_user=User(**current_user), db=db)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@pcva_router.get("/get-configurations", status_code=status.HTTP_200_OK)
async def get_configurations(
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session)
) -> ResponseMainModel:
    try:
        return await get_configurations_service(db=db)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@pcva_router.post("/ml-analysis", status_code=status.HTTP_202_ACCEPTED)
async def analyse_va_with_ml_route(
    va_id: str = Body(..., embed=True),
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session),
) -> ResponseMainModel:
    """Queue an ML analysis for one VA record and return its task id.

    Dispatched rather than computed here: inference runs well past gunicorn's
    --timeout 120 on a modest server, so doing it inline killed the request
    silently. The worker already holds the model in memory.
    """
    from app.tasks.pcva_tasks import analyse_va_with_ml_task

    if not (va_id or "").strip():
        raise HTTPException(status_code=400, detail="A VA record id is required.")

    task = analyse_va_with_ml_task.delay(va_id, (current_user or {}).get("uuid"))
    return ResponseMainModel(
        data={"task_id": task.id, "status": "queued"},
        message="ML analysis started",
    )


@pcva_router.get("/ml-analysis/{task_id}", status_code=status.HTTP_200_OK)
async def get_ml_analysis_status(
    task_id: str,
    current_user: User = Depends(get_current_user),
    db: StandardDatabase = Depends(get_arangodb_session),
) -> ResponseMainModel:
    """Progress and, once finished, the result of a queued ML analysis."""
    from app.shared.services.task_progress_service import TaskProgressService

    progress = await TaskProgressService.get_progress(db, task_id)
    if not progress:
        # Not yet picked up, or expired out of the 24h TTL.
        return ResponseMainModel(
            data={"status": "pending", "progress": 0, "message": "Waiting for a worker..."},
            message="pending",
        )

    return ResponseMainModel(
        data={k: v for k, v in progress.items() if not k.startswith("_")},
        message=progress.get("message", ""),
    )


@pcva_router.get("/concordant-va", status_code=status.HTTP_200_OK)
async def get_concordant_va(
    paging: Optional[bool] = Query(None, alias="paging"),
    page_number: Optional[int] = Query(1, alias="page_number"),
    limit: Optional[int] = Query(10, alias="limit"),
    current_user: User = Depends(get_current_user),
    required_privs: List[str] = Depends(check_privileges([AccessPrivileges.PCVA_VIEW_CONCORDANT_VA])),
    db: StandardDatabase = Depends(get_arangodb_session),
) -> ResponseMainModel:
    """VA records the physicians agree on, at the configured concordance level."""
    allowPaging = paging if paging is not None else True
    return await get_concordant_va_service(allowPaging, page_number, limit, db)
