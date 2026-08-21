#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Search in emails for a specific attachment and also to download it.

It uses the smtplib library that is already integrated in python 3 for
synchronous connections or aiosmtplib for async connections.
"""

from __future__ import annotations

import collections.abc
import os
import re
import smtplib
import ssl
from collections.abc import Iterable
from email.mime.application import MIMEApplication
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.utils import formatdate
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import aiosmtplib

from airflow.providers.common.compat.sdk import AirflowException, AirflowNotFoundException, BaseHook

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Connection
    import logging
logger = logging.getLogger(__name__)


def build_xoauth2_string(username: str, token: str) -> str:
    """Local fallback for older Airflow cores (≤2.11)."""
    logger.debug(">>> Entering build_xoauth2_string(username=%s,token=<redacted>)", username)
    logger.debug("<<< Exiting build_xoauth2_string(username=%s,token=<redacted>)", username)
    return f"user={username}\x01auth=Bearer {token}\x01\x01"


class SmtpHook(BaseHook):
    """
    This hook connects to a mail server by using the smtp protocol.

    .. note:: Please call this Hook as context manager via `with`
        to automatically open and close the connection to the mail server.

    :param smtp_conn_id: The :ref:`smtp connection id <howto/connection:smtp>`
        that contains the information used to authenticate the client.
    """

    conn_name_attr = "smtp_conn_id"
    default_conn_name = "smtp_default"
    conn_type = "smtp"
    hook_name = "SMTP"

    def __init__(self, smtp_conn_id: str = default_conn_name, auth_type: str = "basic") -> None:
        super().__init__()
        logger.debug(">>> Entering __init__(smtp_conn_id=%s,auth_type=%s)", smtp_conn_id, auth_type)
        self.smtp_conn_id = smtp_conn_id
        logger.debug("__init__(self=%s,smtp_conn_id=%s,auth_type=%s): self.smtp_conn_id → %s", self, smtp_conn_id, auth_type, self.smtp_conn_id)
        self.smtp_connection: Connection | None = None
        self._smtp_client: smtplib.SMTP_SSL | smtplib.SMTP | aiosmtplib.SMTP | None = None
        self._auth_type = auth_type
        logger.debug("__init__(self=%s,smtp_conn_id=%s,auth_type=%s): self._auth_type → %s", self, smtp_conn_id, auth_type, self._auth_type)
        self._access_token: str | None = None
        logger.debug("<<< Exiting __init__(smtp_conn_id=%s,auth_type=%s)", smtp_conn_id, auth_type)

    def __enter__(self) -> SmtpHook:
        logger.debug(">>> Entering __enter__()")
        logger.debug("<<< Exiting __enter__()")
        return self.get_conn()

    async def __aenter__(self) -> SmtpHook:
        logger.debug(">>> Entering __aenter__()")
        logger.debug("<<< Exiting __aenter__()")
        return await self.aget_conn()

    def __exit__(self, exc_type, exc_val, exc_tb):
        logger.debug(">>> Entering __exit__(exc_type=%s,exc_val=%s,exc_tb=%s)", exc_type, exc_val, exc_tb)
        self._smtp_client.close()
        logger.debug("<<< Exiting __exit__(exc_type=%s,exc_val=%s,exc_tb=%s)", exc_type, exc_val, exc_tb)

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        logger.debug(">>> Entering __aexit__(exc_type=%s,exc_val=%s,exc_tb=%s)", exc_type, exc_val, exc_tb)
        if self._smtp_client:
            await self._smtp_client.quit()
            logger.debug("<<< Exiting __aexit__(exc_type=%s,exc_val=%s,exc_tb=%s)", exc_type, exc_val, exc_tb)

    def _setup_oauth2(self) -> tuple[str, str]:
        """
        Set up OAuth2 credentials and return token and user identity.

        :return: Tuple of (user_identity, access_token)
        """
        logger.debug(">>> Entering _setup_oauth2()")
        if not self._access_token:
            self._access_token = self._get_oauth2_token()
            logger.debug("_setup_oauth2(): self._access_token → <redacted>")

        user_identity = self.smtp_user or self.from_email
        logger.debug("_setup_oauth2(self=%s): user_identity → %s", self, user_identity)
        if user_identity is None:
            raise AirflowException("smtp_user or from_email must be set for OAuth2 authentication")

        logger.debug("<<< Exiting _setup_oauth2()")
        return user_identity, self._access_token

    def get_conn(self) -> SmtpHook:
        """
        Login to the smtp server.

        .. note:: Please call this Hook as context manager via `with`
            to automatically open and close the connection to the smtp server.

        :return: an authorized SmtpHook object.
        """
        logger.debug(">>> Entering get_conn()")
        if not self._smtp_client:
            try:
                self.smtp_connection = self.get_connection(self.smtp_conn_id)
                logger.debug("get_conn(): self.smtp_connection → %s", self.smtp_connection)
            except AirflowNotFoundException:
                logger.error("Exception in get_conn()", exc_info=True)
                raise AirflowException("SMTP connection is not found.")

            for attempt in range(self.smtp_retry_limit + 1):
                try:
                    self._smtp_client = self._build_client()
                    logger.debug("get_conn(): self._smtp_client → %s", self._smtp_client)
                except smtplib.SMTPServerDisconnected:
                    if attempt == self.smtp_retry_limit:
                        raise AirflowException("Unable to connect to smtp server")
                else:
                    if self.smtp_starttls:
                        self._smtp_client.starttls(context=self._build_ssl_context())
                        self._smtp_client.ehlo()

                    # choose auth
                    if self.auth_type == "oauth2":
                        if not self._access_token:
                            self._access_token = self._get_oauth2_token()
                            logger.debug("get_conn(): self._access_token → <redacted>")
                        user_identity = self.smtp_user or self.from_email
                        logger.debug("get_conn(self=%s): user_identity → %s", self, user_identity)
                        if user_identity is None:
                            raise AirflowException(
                                "smtp_user or from_email must be set for OAuth2 authentication"
                            )
                        self._smtp_client.auth(
                            "XOAUTH2",
                            lambda _=None: build_xoauth2_string(user_identity, self._access_token),
                        )
                    elif self.smtp_user and self.smtp_password:
                        self._smtp_client.login(self.smtp_user, self.smtp_password)
                    break

        logger.debug("<<< Exiting get_conn()")
        return self

    async def aget_conn(self) -> SmtpHook:
        """
        Login to the smtp server (async).

        .. note:: Please call this Hook as context manager via `with`
            to automatically open and close the connection to the smtp server.

        :return: an authorized SmtpHook object.
        """
        logger.debug(">>> Entering aget_conn()")
        if not self._smtp_client:
            try:
                self.smtp_connection = await self.aget_connection(self.smtp_conn_id)
                logger.debug("aget_conn(): self.smtp_connection → %s", self.smtp_connection)
            except AirflowNotFoundException:
                logger.error("Exception in aget_conn()", exc_info=True)
                raise AirflowException("SMTP connection is not found.")

            for attempt in range(self.smtp_retry_limit + 1):
                try:
                    async_client = await self._abuild_client()
                    logger.debug("aget_conn(self=%s): async_client → %s", self, async_client)
                    logger.debug("aget_conn(): async_client → %s", async_client)
                    self._smtp_client = async_client
                    logger.debug("aget_conn(self=%s): self._smtp_client → %s", self, self._smtp_client)
                except aiosmtplib.errors.SMTPServerDisconnected:
                    if attempt == self.smtp_retry_limit:
                        raise AirflowException("Unable to connect to smtp server")
                else:
                    if self.smtp_starttls:
                        await async_client.starttls(tls_context=self._build_ssl_context())
                        await async_client.ehlo()

                    # choose auth
                    if self.auth_type == "oauth2":
                        if not self._access_token:
                            self._access_token = self._get_oauth2_token()
                            logger.debug("aget_conn(): self._access_token → <redacted>")
                        user_identity = self.smtp_user or self.from_email
                        logger.debug("aget_conn(self=%s): user_identity → %s", self, user_identity)
                        if user_identity is None:
                            raise AirflowException(
                                "smtp_user or from_email must be set for OAuth2 authentication"
                            )
                        await async_client.auth_xoauth2(user_identity, self._access_token)
                    elif self.smtp_user and self.smtp_password:
                        await async_client.auth_login(self.smtp_user, self.smtp_password)
                    break

        logger.debug("<<< Exiting aget_conn()")
        return self

    def _build_ssl_context(self) -> ssl.SSLContext | None:
        """
        Return the SSL context configured via the ``ssl_context`` connection extra.

        The default (unset or ``"default"``) returns
        :func:`ssl.create_default_context`, which validates the server
        certificate against the system's trusted CAs. ``"none"`` returns
        ``None`` so callers that explicitly want to skip validation (for
        example, against a self-signed SMTP server in a lab environment)
        can opt out.
        """
        logger.debug(">>> Entering _build_ssl_context()")
        valid_contexts = (None, "default", "none")  # Values accepted for ssl_context configuration
        logger.debug("_build_ssl_context(self=%s): valid_contexts → %s", self, valid_contexts)
        logger.debug("_build_ssl_context(): valid_contexts → %s", valid_contexts)
        if self.ssl_context not in valid_contexts:
            raise RuntimeError(
                f"The connection extra field `ssl_context` must "
                f"be set to 'default' or 'none' but it is set to '{self.ssl_context}'."
            )
        logger.debug("<<< Exiting _build_ssl_context()")
        return None if self.ssl_context == "none" else ssl.create_default_context()

    def _build_client_kwargs(self, is_async: bool) -> dict[str, Any]:
        """Build kwargs appropriate for sync or async SMTP client."""
        logger.debug(">>> Entering _build_client_kwargs(is_async=%s)", is_async)
        kwargs: dict[str, Any] = {"timeout": self.timeout}

        if self.port:
            kwargs["port"] = self.port

        if is_async:
            kwargs["hostname"] = self.host
            kwargs["use_tls"] = self.use_ssl
            kwargs["start_tls"] = self.smtp_starttls if not self.use_ssl else None
            kwargs["tls_context"] = self._build_ssl_context()
        else:
            kwargs["host"] = self.host
            if self.use_ssl:
                kwargs["context"] = self._build_ssl_context()

        logger.debug("<<< Exiting _build_client_kwargs(is_async=%s)", is_async)
        return kwargs

    def _build_client(self) -> smtplib.SMTP_SSL | smtplib.SMTP:
        """Build a synchronous SMTP client."""
        logger.debug(">>> Entering _build_client()")
        client: type[smtplib.SMTP_SSL] | type[smtplib.SMTP] = (
            smtplib.SMTP_SSL if self.use_ssl else smtplib.SMTP
        )
        logger.debug("<<< Exiting _build_client()")
        return client(**self._build_client_kwargs(is_async=False))

    async def _abuild_client(self) -> aiosmtplib.SMTP:
        """
        Build an asynchronous SMTP client.

        Unlike the synchronous client (which connects automatically when instantiated),
        aiosmtplib requires explicit connect() and ehlo() calls. We handle those here
        to keep the async implementation details contained and make aget_conn behavior
        match get_conn.
        """
        logger.debug(">>> Entering _abuild_client()")
        async_client = aiosmtplib.SMTP(**self._build_client_kwargs(is_async=True))
        logger.debug("_abuild_client(self=%s): async_client → %s", self, async_client)
        logger.debug("_abuild_client(): async_client → %s", async_client)
        await async_client.connect()
        await async_client.ehlo()

        logger.debug("<<< Exiting _abuild_client()")
        return async_client

    @classmethod
    def get_connection_form_widgets(cls) -> dict[str, Any]:
        """Return connection widgets to add to connection form."""
        logger.debug(">>> Entering get_connection_form_widgets()")
        logger.debug("get_connection_form_widgets(cls=%s): widget → %s", cls, widget)
        logger.debug("get_connection_form_widgets(cls=%s): validators → %s", cls, validators)
        logger.debug("get_connection_form_widgets(cls=%s): default → %s", cls, default)
        from flask_appbuilder.fieldwidgets import BS3TextFieldWidget
        from flask_babel import lazy_gettext
        from wtforms import BooleanField, IntegerField, StringField
        from wtforms.validators import NumberRange, any_of

        logger.debug("<<< Exiting get_connection_form_widgets()")
        return {
            "from_email": StringField(lazy_gettext("From email"), widget=BS3TextFieldWidget()),
            "timeout": IntegerField(
                lazy_gettext("Connection timeout"),
                validators=[NumberRange(min=0)],
                widget=BS3TextFieldWidget(),
                default=30,
            ),
            "retry_limit": IntegerField(
                lazy_gettext("Number of Retries"),
                validators=[NumberRange(min=0)],
                widget=BS3TextFieldWidget(),
                default=5,
            ),
            "disable_tls": BooleanField(lazy_gettext("Disable TLS"), default=False),
            "disable_ssl": BooleanField(lazy_gettext("Disable SSL"), default=False),
            "subject_template": StringField(
                lazy_gettext("Path to the subject template"), widget=BS3TextFieldWidget()
            ),
            "html_content_template": StringField(
                lazy_gettext("Path to the html content template"), widget=BS3TextFieldWidget()
            ),
            "auth_type": StringField(
                lazy_gettext("Auth Type"),
                widget=BS3TextFieldWidget(),
                description="basic  or  oauth2",
                validators=[any_of(["basic", "oauth2"])],
                default="basic",
            ),
            "access_token": StringField(lazy_gettext("Access Token"), widget=BS3TextFieldWidget()),
            "client_id": StringField(lazy_gettext("Client ID"), widget=BS3TextFieldWidget()),
            "client_secret": StringField(lazy_gettext("Client Secret"), widget=BS3TextFieldWidget()),
            "tenant_id": StringField(lazy_gettext("Tenant ID"), widget=BS3TextFieldWidget()),
            "scope": StringField(lazy_gettext("Scope"), widget=BS3TextFieldWidget()),
        }

    def test_connection(self) -> tuple[bool, str]:
        """Test SMTP connectivity from UI."""
        logger.debug(">>> Entering test_connection()")
        logger.debug("test_connection(): status → %s", status)
        logger.debug("test_connection(): smtp_client → %s", smtp_client)
        logger.debug("test_connection(self=%s): smtp_client → %s", self, smtp_client)
        try:
            smtp_client = self.get_conn()._smtp_client
            if smtp_client is not None:
                smtp_client = cast("smtplib.SMTP_SSL | smtplib.SMTP", smtp_client)
                status = smtp_client.noop()
                logger.debug("test_connection(self=%s): status → %s", self, status)
                if status[0] == 250:
                    return True, "Connection successfully tested"
        except Exception as e:
            logger.error("Exception in test_connection(): %s", str(e), exc_info=True)
            return False, str(e)
        logger.debug("<<< Exiting test_connection()")
        return False, "Failed to establish connection"

    async def atest_connection(self) -> tuple[bool, str]:
        """Test SMTP connectivity (async)."""
        logger.debug(">>> Entering atest_connection()")
        logger.debug("atest_connection(): smtp_client → %s", smtp_client)
        logger.debug("atest_connection(self=%s): smtp_client → %s", self, smtp_client)
        try:
            smtp_client = (await self.aget_conn())._smtp_client
            if smtp_client is None:
                return False, "SMTP client not initialized"

            if isinstance(smtp_client, aiosmtplib.SMTP):
                async_client: aiosmtplib.SMTP = smtp_client
                response = await async_client.noop()
                logger.debug("atest_connection(self=%s): response → %s", self, response)
                if response.code == 250:
                    return True, "Async connection successfully tested"
                return False, f"Connection test failed with code: {response.code}"

        except Exception as e:
            logger.error("Exception in atest_connection(): %s", str(e), exc_info=True)
            return False, str(e)
        logger.debug("<<< Exiting atest_connection()")
        return False, "Failed to establish connection"

    def _build_message(
        self,
        to: str | Iterable[str],
        subject: str | None = None,
        html_content: str | None = None,
        from_email: str | None = None,
        files: list[str] | None = None,
        cc: str | Iterable[str] | None = None,
        bcc: str | Iterable[str] | None = None,
        mime_subtype: str = "mixed",
        mime_charset: str = "utf-8",
        custom_headers: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not self._smtp_client:
            raise AirflowException("The 'smtp_client' should be initialized before!")

        from_email = from_email or self.from_email
        if not from_email:
            raise AirflowException("You should provide `from_email` or define it in the connection.")

        if not subject:
            if self.subject_template is None:
                raise AirflowException(
                    "You should provide `subject` or define `subject_template` in the connection."
                )
            subject = self._read_template(self.subject_template)

        if not html_content:
            if self.html_content_template is None:
                raise AirflowException(
                    "You should provide `html_content` or define `html_content_template` in the connection."
                )
            html_content = self._read_template(self.html_content_template)

        mime_msg, recipients = self._build_mime_message(
            mail_from=from_email,
            to=to,
            subject=subject,
            html_content=html_content,
            files=files,
            cc=cc,
            bcc=bcc,
            mime_subtype=mime_subtype,
            mime_charset=mime_charset,
            custom_headers=custom_headers,
        )

        return {"mime_msg": mime_msg, "recipients": recipients, "from_email": from_email}

    def send_email_smtp(
        self,
        *,
        to: str | Iterable[str],
        subject: str | None = None,
        html_content: str | None = None,
        from_email: str | None = None,
        files: list[str] | None = None,
        dryrun: bool = False,
        cc: str | Iterable[str] | None = None,
        bcc: str | Iterable[str] | None = None,
        mime_subtype: str = "mixed",
        mime_charset: str = "utf-8",
        custom_headers: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        """
        Send an email with html content.

        :param to: Recipient email address or list of addresses.
        :param subject: Email subject. If it's None, the hook will check if there is a path to a subject
            file provided in the connection, and raises an exception if not.
        :param html_content: Email body in HTML format. If it's None, the hook will check if there is a path
            to a html content file provided in the connection, and raises an exception if not.
        :param from_email: Sender email address. If it's None, the hook will check if there is an email
            provided in the connection, and raises an exception if not.
        :param files: List of file paths to attach to the email.
        :param dryrun: If True, the email will not be sent, but all other actions will be performed.
        :param cc: Carbon copy recipient email address or list of addresses.
        :param bcc: Blind carbon copy recipient email address or list of addresses.
        :param mime_subtype: MIME subtype of the email.
        :param mime_charset: MIME charset of the email.
        :param custom_headers: Dictionary of custom headers to include in the email.
        :param kwargs: Additional keyword arguments.

        >>> send_email_smtp(
                'test@example.com', 'foo', '<b>Foo</b> bar', ['/dev/null'], dryrun=True
            )
        """
        msg = self._build_message(
            to=to,
            from_email=from_email,
            subject=subject,
            html_content=html_content,
            files=files,
            cc=cc,
            bcc=bcc,
            mime_subtype=mime_subtype,
            mime_charset=mime_charset,
            custom_headers=custom_headers,
        )
        if not dryrun:
            if self._smtp_client is None:
                raise AirflowException("The SMTP client is not initialized")
            # Casting here to make MyPy happy.
            smtp_client = cast("smtplib.SMTP_SSL | smtplib.SMTP", self._smtp_client)

            for attempt in range(self.smtp_retry_limit + 1):
                try:
                    smtp_client.sendmail(
                        from_addr=msg["from_email"],
                        to_addrs=msg["recipients"],
                        msg=msg["mime_msg"].as_string(),
                    )
                    break
                except Exception as e:
                    if attempt == self.smtp_retry_limit:
                        raise e

    async def asend_email_smtp(
        self,
        *,
        to: str | Iterable[str],
        subject: str | None = None,
        html_content: str | None = None,
        from_email: str | None = None,
        files: list[str] | None = None,
        dryrun: bool = False,
        cc: str | Iterable[str] | None = None,
        bcc: str | Iterable[str] | None = None,
        mime_subtype: str = "mixed",
        mime_charset: str = "utf-8",
        custom_headers: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        """
        Send an email with html content.

        :param to: Recipient email address or list of addresses.
        :param subject: Email subject. If it's None, the hook will check if there is a path to a subject
            file provided in the connection, and raises an exception if not.
        :param html_content: Email body in HTML format. If it's None, the hook will check if there is a path
            to a html content file provided in the connection, and raises an exception if not.
        :param from_email: Sender email address. If it's None, the hook will check if there is an email
            provided in the connection, and raises an exception if not.
        :param files: List of file paths to attach to the email.
        :param dryrun: If True, the email will not be sent, but all other actions will be performed.
        :param cc: Carbon copy recipient email address or list of addresses.
        :param bcc: Blind carbon copy recipient email address or list of addresses.
        :param mime_subtype: MIME subtype of the email.
        :param mime_charset: MIME charset of the email.
        :param custom_headers: Dictionary of custom headers to include in the email.
        :param kwargs: Additional keyword arguments.

        >>> send_email_smtp(
                'test@example.com', 'foo', '<b>Foo</b> bar', ['/dev/null'], dryrun=True
            )
        """
        msg = self._build_message(
            to=to,
            subject=subject,
            html_content=html_content,
            from_email=from_email,
            files=files,
            cc=cc,
            bcc=bcc,
            mime_subtype=mime_subtype,
            mime_charset=mime_charset,
            custom_headers=custom_headers,
        )
        if self._smtp_client is None:
            raise AirflowException("The SMTP client is not initialized")
        # Casting here to make MyPy happy.
        smtp_client = cast("aiosmtplib.SMTP", self._smtp_client)

        if not dryrun:
            for attempt in range(self.smtp_retry_limit + 1):
                try:
                    #  The async version of sendmail only supports positional arguments for some reason.
                    await smtp_client.sendmail(
                        msg["from_email"],
                        msg["recipients"],
                        msg["mime_msg"].as_string(),
                    )
                    break
                except Exception as e:
                    if attempt == self.smtp_retry_limit:
                        raise e

    def _build_mime_message(
        self,
        mail_from: str | None,
        to: str | Iterable[str],
        subject: str,
        html_content: str,
        files: list[str] | None = None,
        cc: str | Iterable[str] | None = None,
        bcc: str | Iterable[str] | None = None,
        mime_subtype: str = "mixed",
        mime_charset: str = "utf-8",
        custom_headers: dict[str, Any] | None = None,
    ) -> tuple[MIMEMultipart, list[str]]:
        """
        Build a MIME message that can be used to send an email and returns a full list of recipients.

        :param mail_from: Email address to set as the email's "From" field.
        :param to: A string or iterable of strings containing email addresses
            to set as the email's "To" field.
        :param subject: The subject of the email.
        :param html_content: The content of the email in HTML format.
        :param files: A list of paths to files to be attached to the email.
        :param cc: A string or iterable of strings containing email addresses
            to set as the email's "CC" field.
        :param bcc: A string or iterable of strings containing email addresses
            to set as the email's "BCC" field.
        :param mime_subtype: The subtype of the MIME message. Default: "mixed".
        :param mime_charset: The charset of the email. Default: "utf-8".
        :param custom_headers: Additional headers to add to the MIME message.
            No validations are run on these values, and they should be able to be encoded.
        :return: A tuple containing the email as a MIMEMultipart object and
            a list of recipient email addresses.
        """
        to = self._get_email_address_list(to)

        msg = MIMEMultipart(mime_subtype)
        msg["Subject"] = subject
        if mail_from:
            msg["From"] = mail_from
        msg["To"] = ", ".join(to)
        recipients = to
        if cc:
            cc = self._get_email_address_list(cc)
            msg["CC"] = ", ".join(cc)
            recipients += cc

        if bcc:
            # don't add bcc in header
            bcc = self._get_email_address_list(bcc)
            recipients += bcc

        msg["Date"] = formatdate(localtime=True)
        mime_text = MIMEText(html_content, "html", mime_charset)
        msg.attach(mime_text)

        for fname in files or []:
            basename = os.path.basename(fname)
            with open(fname, "rb") as file:
                part = MIMEApplication(file.read(), Name=basename)
                part["Content-Disposition"] = f'attachment; filename="{basename}"'
                part["Content-ID"] = f"<{basename}>"
                msg.attach(part)

        if custom_headers:
            for header_key, header_value in custom_headers.items():
                msg[header_key] = header_value

        return msg, recipients

    def _get_email_address_list(self, addresses: str | Iterable[str]) -> list[str]:
        """
        Return a list of email addresses from the provided input.

        :param addresses: A string or iterable of strings containing email addresses.
        :return: A list of email addresses.
        :raises TypeError: If the input is not a string or iterable of strings.
        """
        logger.debug(">>> Entering _get_email_address_list(addresses=%s)", addresses)
        if isinstance(addresses, str):
            return self._get_email_list_from_str(addresses)
        if isinstance(addresses, collections.abc.Iterable):
            if not all(isinstance(item, str) for item in addresses):
                raise TypeError("The items in your iterable must be strings.")
            logger.debug("<<< Exiting _get_email_address_list(addresses=%s)", addresses)
            return list(addresses)
        raise TypeError(f"Unexpected argument type: Received '{type(addresses).__name__}'.")

    def _get_email_list_from_str(self, addresses: str) -> list[str]:
        """
        Extract a list of email addresses from a string.

        The string can contain multiple email addresses separated by
        any of the following delimiters: ',' or ';'.

        :param addresses: A string containing one or more email addresses.
        :return: A list of email addresses.
        """
        logger.debug(">>> Entering _get_email_list_from_str(addresses=%s)", addresses)
        pattern = r"\s*[,;]\s*"
        logger.debug("_get_email_list_from_str(addresses=%s): pattern → %s", addresses, pattern)
        logger.debug("<<< Exiting _get_email_list_from_str(addresses=%s)", addresses)
        return re.split(pattern, addresses)

    def _get_oauth2_token(self) -> str:
        """
        Return a valid OAuth 2.0 access-token.

        If access_token provided in connection extra, then use it.
        Else, try MSAL client-credential flow when client_id & client_secret exist.
        """
        logger.debug(">>> Entering _get_oauth2_token()")
        extra = self.conn.extra_dejson
        logger.debug("_get_oauth2_token(self=%s): extra → %s", self, extra)

        if token := extra.get("access_token"):
            return token

        client_id = extra.get("client_id")
        logger.debug("_get_oauth2_token(self=%s): client_id → %s", self, client_id)
        logger.debug("_get_oauth2_token(self=%s): authority → %s", self, authority)
        logger.debug("_get_oauth2_token(self=%s): client_credential → %s", self, client_credential)
        client_secret = extra.get("client_secret")
        logger.debug("_get_oauth2_token(self=%s): client_secret → %s", self, client_secret)
        tenant_id = extra.get("tenant_id", "common")
        logger.debug("_get_oauth2_token(self=%s): tenant_id → %s", self, tenant_id)
        scope = extra.get("scope", "https://outlook.office.com/.default")
        logger.debug("_get_oauth2_token(self=%s): scope → %s", self, scope)

        if client_id and client_secret:
            from msal import ConfidentialClientApplication

            app = ConfidentialClientApplication(
                client_id=client_id,
                client_credential=client_secret,
                authority=f"https://login.microsoftonline.com/{tenant_id}",
            )
            result = app.acquire_token_for_client(scopes=[scope])
            if "access_token" not in result:
                raise AirflowException(f"Unable to obtain access token: {result.get('error_description')}")
            logger.debug("<<< Exiting _get_oauth2_token()")
            return result["access_token"]

        raise AirflowException(
            "auth_type='oauth2' but neither 'access_token' nor client credentials supplied in connection extra."
        )

    @cached_property
    def conn(self) -> Connection:
        logger.debug(">>> Entering conn()")
        if not self.smtp_connection:
            raise AirflowException("The smtp connection should be loaded before!")
        logger.debug("<<< Exiting conn()")
        return self.smtp_connection

    @property
    def smtp_retry_limit(self) -> int:
        logger.debug(">>> Entering smtp_retry_limit()")
        logger.debug("<<< Exiting smtp_retry_limit()")
        return int(self.conn.extra_dejson.get("retry_limit", 5))

    @property
    def from_email(self) -> str | None:
        logger.debug(">>> Entering from_email()")
        logger.debug("<<< Exiting from_email()")
        return self.conn.extra_dejson.get("from_email")

    @property
    def smtp_user(self) -> str:
        logger.debug(">>> Entering smtp_user()")
        logger.debug("<<< Exiting smtp_user()")
        return self.conn.login if self.conn.login else ""

    @property
    def smtp_password(self) -> str:
        logger.debug(">>> Entering smtp_password()")
        logger.debug("<<< Exiting smtp_password()")
        return self.conn.password if self.conn.password else ""

    @property
    def smtp_starttls(self) -> bool:
        logger.debug(">>> Entering smtp_starttls()")
        logger.debug("<<< Exiting smtp_starttls()")
        return not bool(self.conn.extra_dejson.get("disable_tls", False))

    @property
    def host(self) -> str:
        logger.debug(">>> Entering host()")
        logger.debug("<<< Exiting host()")
        return self.conn.host if self.conn.host else ""

    @property
    def port(self) -> int:
        logger.debug(">>> Entering port()")
        logger.debug("<<< Exiting port()")
        return cast("int", self.conn.port)

    @property
    def timeout(self) -> int:
        logger.debug(">>> Entering timeout()")
        logger.debug("<<< Exiting timeout()")
        return int(self.conn.extra_dejson.get("timeout", 30))

    @property
    def use_ssl(self) -> bool:
        logger.debug(">>> Entering use_ssl()")
        logger.debug("<<< Exiting use_ssl()")
        return not bool(self.conn.extra_dejson.get("disable_ssl", False))

    @property
    def subject_template(self) -> str | None:
        logger.debug(">>> Entering subject_template()")
        logger.debug("<<< Exiting subject_template()")
        return self.conn.extra_dejson.get("subject_template")

    @property
    def html_content_template(self) -> str | None:
        logger.debug(">>> Entering html_content_template()")
        logger.debug("<<< Exiting html_content_template()")
        return self.conn.extra_dejson.get("html_content_template")

    @property
    def ssl_context(self) -> str | None:
        logger.debug(">>> Entering ssl_context()")
        logger.debug("<<< Exiting ssl_context()")
        return self.conn.extra_dejson.get("ssl_context")

    @property
    def auth_type(self) -> str:
        logger.debug(">>> Entering auth_type()")
        logger.debug("<<< Exiting auth_type()")
        return self.conn.extra_dejson.get("auth_type", self._auth_type)

    @property
    def access_token(self) -> str | None:
        logger.debug(">>> Entering access_token()")
        if self._access_token:
            return self._access_token
        token = self.conn.extra_dejson.get("access_token")
        logger.warning("access_token(self=%s): token → %s", self, token)
        if token:
            self._access_token = token
            logger.debug("access_token(self=%s): self._access_token → %s", self, self._access_token)
        logger.debug("<<< Exiting access_token()")
        return self._access_token

    @staticmethod
    def _read_template(template_path: str) -> str:
        """
        Read the content of a template file.

        :param template_path: The path to the template file.
        :return: The content of the template file.
        """
        logger.debug(">>> Entering _read_template(template_path=%s)", template_path)
        logger.debug("<<< Exiting _read_template(template_path=%s)", template_path)
        return Path(template_path).read_text()

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom field behaviour."""
        logger.debug(">>> Entering get_ui_field_behaviour()")
        return {
            "hidden_fields": ["schema", "extra"],
            "relabeling": {},
        }
