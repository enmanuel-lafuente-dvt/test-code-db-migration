import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime
from pyspark.sql import DataFrame as SparkDataFrame
from typing import Dict, Any, Optional, List
import json
import requests


# --- Exported functions (para usar con import *) ---
__all__ = ["get_notebook_name", "send_database_alert"]

def get_notebook_name(dbutils):
    notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    if notebook_path is not None:
        return notebook_path.split("/")[-1]  # Extracts the notebook name from the path
    return None


# --- Función de envío de email para monitoreo de bases de datos ---

# ===== FUNCIONES AUXILIARES =====


def dataframe_to_html_table(spark_df: SparkDataFrame, max_rows: int = 10) -> tuple[str, int]:
    """
    Convierte un DataFrame de PySpark a una tabla HTML formateada.
    
    Args:
        spark_df: DataFrame de PySpark
        max_rows: Número máximo de filas a mostrar
        
    Returns:
        tuple: (html_string, total_count)
    """
    try:
        # Obtener el total de registros
        total_count = spark_df.count()
        
        # Si no hay datos, retornar mensaje
        if total_count == 0:
            return "<p>No se encontraron registros.</p>", 0
        
        # Obtener columnas
        columns = spark_df.columns
        
        # Limitar filas y obtener datos
        rows = spark_df.limit(max_rows).collect()
        
        # Construir la tabla HTML 
        html = '<table class="data-table">\n<thead>\n<tr>\n'
        
        # Headers
        for col in columns:
            # Formatear nombres de columnas (separar camelCase)
            formatted_col = ''.join([' ' + c if c.isupper() else c for c in col]).strip()
            html += f'<th>{formatted_col}</th>\n'
        html += '</tr>\n</thead>\n<tbody>\n'
        
        # Filas de datos
        for row in rows:
            html += '<tr>\n'
            for col in columns:
                value = row[col]
                
                # Formateo según el tipo de dato
                if value is None:
                    formatted_value = '<span style="color: #999;">N/A</span>'
                elif isinstance(value, (int, float)):
                    formatted_value = f'{value:,.2f}' if isinstance(value, float) else str(value)
                elif isinstance(value, (datetime, date)):
                    formatted_value = value.strftime('%Y-%m-%d %H:%M:%S')
                else:
                    formatted_value = str(value)
                
                # Decidir alineación basada en el contenido
                if isinstance(value, (int, float)) or (value is not None and len(str(value)) < 20):
                    # Centrar valores numéricos y texto corto
                    html += f'<td style="text-align: center;">{formatted_value}</td>\n'
                else:
                    # Alinear a la izquierda texto largo
                    html += f'<td>{formatted_value}</td>\n'
                    
            html += '</tr>\n'
        
        html += '</tbody>\n</table>\n'
        
        # Añadir nota sobre el total de registros si hay más
        if total_count > max_rows:
            html += f'<p style="font-size: 12px; color: #666; margin-top: 10px;">'
            html += f'Mostrando {max_rows} de {total_count} registros afectados</p>'
        
        return html, total_count
        
    except Exception as e:
        return f"<p>Error al procesar DataFrame: {str(e)}</p>", 0


def format_json_context(context_json: Dict[str, Any]) -> str:
    """
    Formatea un diccionario JSON para visualización en HTML.
    
    Args:
        context_json: Diccionario con contexto del error
        
    Returns:
        str: HTML formateado
    """
    try:
        html = '<div class="context-section">\n'
        html += '<div class="context-title">Contexto del Error</div>\n'
        
        # Procesar cada sección del JSON
        for key, value in context_json.items():
            if key == "thresholds" and isinstance(value, dict):
                # Mostrar umbrales vs valores actuales
                html += '<div class="context-item"><span class="context-key">Umbrales:</span></div>\n'
                html += '<div style="padding-left: 40px;">\n'
                for threshold_key, threshold_value in value.items():
                    formatted_key = threshold_key.replace('_', ' ').title()
                    html += f'<div>{formatted_key}: {threshold_value}</div>\n'
                html += '</div>\n'
                
            elif key == "affected_systems" and isinstance(value, list):
                # Lista de sistemas afectados
                html += f'''<div class="context-item">
                    <span class="context-key">Sistemas Afectados:</span>
                    <span class="context-value">{", ".join(value)}</span>
                </div>\n'''
                                
            elif isinstance(value, dict):
                # Otros diccionarios anidados
                html += f'<div class="context-item"><span class="context-key">{key.replace("_", " ").title()}:</span></div>\n'
                html += '<div style="padding-left: 40px;">\n'
                for sub_key, sub_value in value.items():
                    formatted_key = sub_key.replace('_', ' ').title()
                    html += f'<div>{formatted_key}: {sub_value}</div>\n'
                html += '</div>\n'
                
            else:
                # Valores simples
                formatted_key = key.replace('_', ' ').title()
                html += f'''<div class="context-item">
                    <span class="context-key">{formatted_key}:</span>
                    <span class="context-value">{value}</span>
                </div>\n'''
        
        html += '</div>\n'
        return html
        
    except Exception as e:
        return f'<div class="context-section">Error al procesar contexto: {str(e)}</div>'


def validate_inputs(dataframe: Optional[SparkDataFrame], 
                   context_json: Optional[Dict[str, Any]]) -> tuple[bool, str]:
    """
    Valida los inputs opcionales de la función.
    
    Args:
        dataframe: DataFrame opcional de PySpark
        context_json: Diccionario JSON opcional
        
    Returns:
        tuple: (is_valid, error_message)
    """
    # Validar DataFrame
    if dataframe is not None:
        try:
            # Verificar que tenga los métodos esperados de un DataFrame
            if not (hasattr(dataframe, 'count') and 
                    hasattr(dataframe, 'collect') and 
                    hasattr(dataframe, 'columns')):
                return False, "El parámetro 'dataframe' no tiene los métodos esperados de un DataFrame"
            
            # Verificar que no esté vacío
            if dataframe.count() == 0:
                return False, "El DataFrame proporcionado está vacío"
                
        except Exception as e:
            return False, f"Error al validar DataFrame: {str(e)}"
    
    # Validar JSON
    if context_json is not None:
        if not isinstance(context_json, dict):
            return False, "El parámetro 'context_json' debe ser un diccionario"
        
        # Verificar que el diccionario no esté vacío
        if not context_json:
            return False, "El diccionario de contexto está vacío"
    
    return True, ""


def get_email_template():
    """
    Retorna el template HTML con placeholders para secciones dinámicas.
    Mantiene el estilo original pero añade soporte para DataFrame y JSON.
    """
    
    template = """
    <!DOCTYPE html>
    <html>
    <head>
        <meta charset="utf-8">
        <style>
            body {{
                font-family: Arial, sans-serif;
                margin: 0;
                padding: 20px;
                background-color: #f5f5f5;
            }}
            .alert-container {{
                background-color: white;
                border-radius: 8px;
                padding: 20px;
                box-shadow: 0 2px 4px rgba(0,0,0,0.1);
                /* Cambios para adaptarse al contenido */
                width: fit-content;
                min-width: 600px;
                max-width: 95%;
                margin: 0 auto;
            }}
            .alert-header {{
                background-color: #FFE6E6;
                color: #FF4444;
                padding: 15px;
                border-radius: 5px;
                border-left: 5px solid #FF4444;
                margin-bottom: 20px;
            }}
            .alert-prefix {{
                font-weight: bold;
                font-size: 16px;
                margin-bottom: 15px;
            }}
            .alert-content {{
                font-size: 14px;
                line-height: 1.6;
                color: #333;
            }}
            .alert-content strong {{
                color: #555;
            }}
            .separator {{
                margin: 15px 0;
                border: none;
                border-top: 1px solid #ddd;
            }}
            .automated-message {{
                font-style: italic;
                color: #666;
                font-size: 13px;
            }}
            .timestamp {{
                color: #666;
                font-size: 12px;
                margin-top: 20px;
                text-align: left;
                border-top: 1px solid #eee;
                padding-top: 10px;
            }}
            
            .data-table {{
                width: 100%;
                border-collapse: collapse;
                margin: 15px 0;
                font-size: 13px;
            }}
            .data-table th {{
                background-color: #f0f0f0;
                padding: 8px;
                text-align: left;
                border-bottom: 2px solid #ddd;
            }}
            .data-table td {{
                padding: 8px;
                border-bottom: 1px solid #eee;
            }}
            .context-section {{
                background-color: #f9f9f9;
                padding: 15px;
                margin: 15px 0;
                border-radius: 5px;
            }}
            .context-title {{
                font-weight: bold;
                margin-bottom: 10px;
            }}
            .context-item {{
                margin: 5px 0;
            }}
            .context-key {{
                font-weight: bold;
                display: inline-block;
                min-width: 150px;
            }}
            .action-items {{
                background-color: #FFF9E6;
                border-left: 4px solid #FFC107;
                padding: 15px;
                margin: 15px 0;
            }}
            .action-items ul {{
                margin: 10px 0;
                padding-left: 20px;
            }}
        </style>
    </head>
    <body>
        <div class="alert-container">
            <div class="alert-header">
                <div class="alert-content">
                    <strong>Database:</strong> {database}<br>
                    <strong>Tabla:</strong> {table}<br>
                    <strong>Fecha/Hora:</strong> {timestamp}<br>
                    <strong>Delay:</strong> {data_loss}<br>
                    {error_details}
                </div>
            </div>
            
            {dataframe_section}
            
            {context_section}
            
            {actions_section}
            
            <div class="timestamp">
                <strong>Enviado:</strong> {send_timestamp}<br>
                <span class="automated-message">Mensaje automatizado - No responder</span>
            </div>
        </div>
    </body>
    </html>
    """
    
    return template


def generate_actions_html(context_json: Dict[str, Any]) -> str:
    """
    Genera HTML para la sección de acciones basado en el contexto.
    
    Args:
        context_json: Diccionario con contexto del error
        
    Returns:
        str: HTML de acciones o cadena vacía
    """
    if "actions" in context_json and isinstance(context_json["actions"], list):
        html = '<div class="action-items">\n'
        html += '<strong>Acciones Recomendadas:</strong>\n'
        html += '<ul>\n'
        for action in context_json["actions"]:
            html += f'<li>{action}</li>\n'
        html += '</ul>\n'
        html += '</div>\n'
        return html
    return ""


def send_database_alert(subject, database, table, timestamp, error_details,
                       tenant_id, client_id, client_secret, sender_email,
                       recipients, dataframe=None, context_json=None, data_loss=None, 
                       df_max_rows=10):
    """
    Envía alerta de error en base de datos usando Microsoft Graph API
    
    Args:
        subject: Asunto del correo electrónico
        database: Nombre de la base de datos
        table: Nombre de la tabla de monitoreo
        timestamp: Timestamp del error
        error_details: Detalles del error
        tenant_id: ID del tenant de Azure AD
        client_id: ID de la aplicación
        client_secret: Secret de la aplicación
        sender_email: Email desde el cual se enviará
        recipients: Lista de destinatarios
        dataframe: DataFrame de PySpark con registros afectados (opcional)
        context_json: Diccionario con contexto adicional del error (opcional)
        data_loss: Valor de Estimated Data Loss (opcional)
        df_max_rows: Número máximo de filas a mostrar del DataFrame (default: 10)
    
    Returns:
        bool: True si el envío fue exitoso, False en caso contrario
    """
    
    try:
        # Validar inputs opcionales
        is_valid, error_msg = validate_inputs(dataframe, context_json)
        if not is_valid:
            print(f"Advertencia en validación de inputs: {error_msg}")
            # Continuar con el envío sin los datos problemáticos
            if "dataframe" in error_msg.lower():
                dataframe = None
            if "context" in error_msg.lower():
                context_json = None
        
        # Paso 1: Obtener token OAuth2
        token_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
        token_data = {
            "client_id": client_id,
            "scope": "https://graph.microsoft.com/.default",
            "client_secret": client_secret,
            "grant_type": "client_credentials"
        }
        
        token_response = requests.post(token_url, data=token_data)
        token_response.raise_for_status()
        access_token = token_response.json().get("access_token")
        
        if not access_token:
            raise Exception("No se pudo obtener el token OAuth2.")
        
        # Generar secciones dinámicas del HTML
        dataframe_section = ""
        context_section = ""
        actions_section = ""
        
        # Procesar DataFrame si existe
        if dataframe is not None:
            try:
                html_table, total_records = dataframe_to_html_table(dataframe, df_max_rows)
                if html_table:
                    dataframe_section = f'''
                    <div style="margin: 20px 0;">
                        <h3 style="color: #333; margin-bottom: 10px;">Registros Afectados</h3>
                        {html_table}
                    </div>
                    '''
            except Exception as df_error:
                print(f"Error procesando DataFrame: {df_error}")
                # Continuar sin la sección de DataFrame
        
        # Procesar JSON si existe
        if context_json is not None:
            try:
                # Generar sección de contexto
                context_html = format_json_context(context_json)
                if context_html:
                    context_section = context_html
                
                # Generar sección de acciones si existe
                actions_html = generate_actions_html(context_json)
                if actions_html:
                    actions_section = actions_html
                    
            except Exception as json_error:
                print(f"Error procesando JSON: {json_error}")
                # Continuar sin las secciones de JSON
        
        # Obtener template HTML
        html_template = get_email_template()
        
        # Generar timestamp de envío
        send_timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        # Formatear el contenido HTML final
        html_content = html_template.format(
            database=database,
            table=table,
            timestamp=timestamp,
            data_loss=data_loss if data_loss else "N/A",
            error_details=error_details,
            send_timestamp=send_timestamp,
            dataframe_section=dataframe_section,
            context_section=context_section,
            actions_section=actions_section
        )
        
        # Construir lista de destinatarios en formato Graph API
        to_recipients = []
        for recipient in recipients:
            to_recipients.append({
                "emailAddress": {
                    "address": recipient
                }
            })
        
        # Paso 2: Construir y enviar el mensaje
        mail_message = {
            "message": {
                "subject": subject,
                "body": {
                    "contentType": "HTML",
                    "content": html_content
                },
                "toRecipients": to_recipients,
                "from": {
                    "emailAddress": {
                        "address": sender_email
                    }
                }
            },
            "saveToSentItems": True
        }
        
        # Enviar el correo
        send_mail_url = f"https://graph.microsoft.com/v1.0/users/{sender_email}/sendMail"
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json"
        }
        
        response = requests.post(send_mail_url, json=mail_message, headers=headers)
        
        if response.status_code == 202:
            print(f"Alerta de base de datos enviada correctamente a {len(recipients)} destinatarios")
            
            # Log adicional si se incluyeron datos extra
            if dataframe is not None:
                print(f"  - Se incluyó tabla con registros afectados")
            if context_json is not None:
                print(f"  - Se incluyó contexto adicional del error")
            
            return True
        else:
            print(f"Error al enviar alerta: {response.status_code} - {response.text}")
            return False
        
    except requests.exceptions.RequestException as req_error:
        print(f"Error en la petición HTTP: {req_error}")
        return False
    except Exception as e:
        print(f"Error enviando alerta por email: {e}")
        return False